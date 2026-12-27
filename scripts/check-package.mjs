// Packs the package as `npm publish` would, installs the tarball into an
// empty project outside this repository, and checks the result the way a
// user would meet it: every "exports" target is in the tarball, nothing
// but build output and docs is, the packed README matches its source, every
// built file has a source file, each entry point imports, a job runs, and
// typed code compiles against the installed declarations with library
// checking on.
import { execFileSync } from "node:child_process";
import {
	cpSync,
	existsSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	rmSync,
	symlinkSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const manifest = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
const failures = [];
const directory = mkdtempSync(join(tmpdir(), "flink-typescript-package-"));

try {
	// Publishing runs prepack from a clean build. Keep that build separate from
	// the workspace so other checks can use its dist/ while this one runs.
	const staging = join(directory, "package-source");
	mkdirSync(staging);
	const inputs = new Set([
		"package.json",
		"package-lock.json",
		"tsconfig.json",
		".gitignore",
		".npmignore",
		"src",
		"scripts",
		...manifest.files.filter((path) => path !== "dist"),
	]);
	for (const path of inputs) {
		const source = join(root, path);
		if (existsSync(source))
			cpSync(source, join(staging, path), { recursive: true });
	}
	symlinkSync(
		join(root, "node_modules"),
		join(staging, "node_modules"),
		"junction",
	);
	const output = execFileSync(
		"npm",
		["pack", "--json", "--pack-destination", directory],
		{
			cwd: staging,
			encoding: "utf8",
			stdio: ["ignore", "pipe", "pipe"],
			shell: process.platform === "win32",
		},
	);
	const [packed] = JSON.parse(output.slice(output.indexOf("[")));
	const files = new Set(packed.files.map(({ path }) => path));
	if (!files.has("README.md")) {
		failures.push("README.md is not included in the packed package");
	}

	for (const [entry, conditions] of Object.entries(manifest.exports)) {
		const targets =
			typeof conditions === "string" ? [conditions] : Object.values(conditions);
		for (const target of targets) {
			const path = target.replace(/^\.\//u, "");
			if (!files.has(path)) {
				failures.push(`exports["${entry}"] points at ${path}, not packed`);
			}
		}
	}
	for (const path of files) {
		if (!/^(?:dist|docs)\/|^[^/]+$/u.test(path)) {
			failures.push(`${path} is packed but is neither build output nor docs`);
		}
		const built = /^dist\/(.+?)(?:\.d\.ts|\.js)(?:\.map)?$/u.exec(path);
		if (built && !existsSync(join(root, "src", `${built[1]}.ts`))) {
			failures.push(`${path} has no source file; is it stale build output?`);
		}
	}

	const consumer = join(directory, "consumer");
	const installed = join(consumer, "node_modules", "flink-typescript");
	mkdirSync(installed, { recursive: true });
	execFileSync("tar", [
		"-xzf",
		join(directory, packed.filename),
		"-C",
		installed,
		"--strip-components=1",
	]);
	const sourceReadme = readFileSync(join(root, "README.md"));
	const installedReadmePath = join(installed, "README.md");
	if (!existsSync(installedReadmePath)) {
		failures.push("installed package is missing README.md");
	} else if (sourceReadme.length === 0) {
		failures.push("source README.md is empty");
	} else if (!readFileSync(installedReadmePath).equals(sourceReadme)) {
		failures.push("packed README.md does not match the source README.md");
	}
	// Link runtime dependencies and peers into the isolated consumer.
	for (const name of [
		...Object.keys(manifest.dependencies ?? {}),
		"kafkajs",
		"iceberg-typescript",
		"@types/node",
	]) {
		const target = join(consumer, "node_modules", name);
		mkdirSync(join(target, ".."), { recursive: true });
		symlinkSync(join(root, "node_modules", name), target, "junction");
	}
	writeFileSync(
		join(consumer, "package.json"),
		JSON.stringify({ name: "consumer", private: true, type: "module" }),
	);

	writeFileSync(
		join(consumer, "run.mjs"),
		`import { collectSink, StreamExecutionEnvironment, TableEnvironment } from "flink-typescript";
import * as iceberg from "flink-typescript/iceberg";
import * as worker from "flink-typescript/worker";

if (typeof iceberg.icebergCheckpointedAppendSink !== "function") throw new Error("iceberg entry point");
if (typeof worker.startRemoteWorkerGroup !== "function") throw new Error("worker entry point");
const environment = new StreamExecutionEnvironment();
const sink = environment
	.fromElements(1, 2, 3)
	.mapSync((value) => value * 2)
	.sinkTo(collectSink());
const result = await environment.execute("package-check");
const values = sink.valueFrom(result).map((record) => record.value);
if (values.join(",") !== "2,4,6") throw new Error(\`job produced \${values}\`);
const sqlEnvironment = new StreamExecutionEnvironment();
const tables = TableEnvironment.create(sqlEnvironment);
const matches = tables.sqlQuery("SELECT REGEXP('ab12', '[a-z]+[0-9]+') AS matched");
const regexSink = matches.toDataStream().sinkTo(collectSink());
const regexResult = await sqlEnvironment.execute("package-regex-check");
if (regexSink.valueFrom(regexResult)[0]?.value.matched !== true) throw new Error("regex engine");
`,
	);
	try {
		execFileSync(process.execPath, ["run.mjs"], {
			cwd: consumer,
			stdio: "pipe",
			encoding: "utf8",
		});
	} catch (error) {
		failures.push(`running the installed package failed:\n${error.stderr}`);
	}

	writeFileSync(
		join(consumer, "typed.mts"),
		`import {
	collectSink,
	StreamExecutionEnvironment,
	type DataStream,
	type StreamExecutionResult,
} from "flink-typescript";
import type {
	IcebergCheckpointAppendControls,
	IcebergCheckpointedAppendOptions,
} from "flink-typescript/iceberg";
import type { RemoteWorkerGroupOptions } from "flink-typescript/worker";

const environment = new StreamExecutionEnvironment();
const doubled: DataStream<number> = environment
	.fromElements(1, 2, 3)
	.mapSync((value) => value * 2);
const sink = doubled.sinkTo(collectSink());
export async function run(): Promise<readonly number[]> {
	const result: StreamExecutionResult = await environment.execute("typed");
	return sink.valueFrom(result).map((record) => record.value);
}
export type Options = [
	IcebergCheckpointedAppendOptions<IcebergCheckpointAppendControls>,
	RemoteWorkerGroupOptions,
];
// @ts-expect-error graph-building internals are not published.
environment.addTransform;
`,
	);
	writeFileSync(
		join(consumer, "tsconfig.json"),
		JSON.stringify({
			compilerOptions: {
				target: "ES2022",
				lib: ["ES2022"],
				module: "NodeNext",
				moduleResolution: "NodeNext",
				strict: true,
				exactOptionalPropertyTypes: true,
				skipLibCheck: false,
				noEmit: true,
				types: ["node"],
			},
			files: ["typed.mts"],
		}),
	);
	try {
		execFileSync(
			process.execPath,
			[join(root, "node_modules/typescript/bin/tsc"), "-p", consumer],
			{ stdio: "pipe", encoding: "utf8" },
		);
	} catch (error) {
		failures.push(
			`typechecking against the installed package failed:\n${error.stdout}${error.stderr}`,
		);
	}

	if (failures.length > 0) {
		for (const failure of failures) console.error(failure);
		process.exitCode = 1;
	} else {
		console.log(
			`Packed ${files.size} files (${Math.round(packed.size / 1024)} kB); ` +
				"the installed package imports, runs a job, and typechecks",
		);
	}
} finally {
	rmSync(directory, { recursive: true, force: true });
}
