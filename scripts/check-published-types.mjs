// Compiles the compile-time API tests in type-tests/ against the built
// package's declaration files, as a user would import them, rather than
// against src/. Library checking stays on, so errors inside the published
// .d.ts files fail too. It also compiles each entry point alone with no
// ambient types, as in a consumer with `types: []`, so each must bring in
// the Node types its declarations use. Run `npm run build` first.
import { execFile } from "node:child_process";
import {
	mkdtempSync,
	readdirSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const root = fileURLToPath(new URL("..", import.meta.url));
const entryPoints = new Map([
	["../src/index.js", "flink-typescript"],
	["../src/iceberg/index.js", "flink-typescript/iceberg"],
	["../src/worker.js", "flink-typescript/worker"],
]);
const compilerOptions = {
	target: "ES2022",
	lib: ["ES2022"],
	module: "NodeNext",
	moduleResolution: "NodeNext",
	strict: true,
	exactOptionalPropertyTypes: true,
	noUncheckedIndexedAccess: true,
	skipLibCheck: false,
	noEmit: true,
	types: [],
};

/** Typechecks the files of one program; resolves to its errors, if any. */
async function typecheck(directory, config, files) {
	writeFileSync(
		join(directory, config),
		JSON.stringify({ compilerOptions, files }),
	);
	try {
		await promisify(execFile)(
			process.execPath,
			[
				join(root, "node_modules/typescript/bin/tsc"),
				"-p",
				join(directory, config),
			],
			{ encoding: "utf8", maxBuffer: 64 * 1024 * 1024 },
		);
		return "";
	} catch (error) {
		return `${error.stdout ?? ""}${error.stderr ?? ""}` || String(error);
	}
}

// Self-referencing the package by name resolves through package.json
// "exports", so the tests must live inside the package directory.
const directory = mkdtempSync(join(root, ".tmp-published-types-"));
try {
	const names = [];
	for (const file of readdirSync(join(root, "type-tests"))) {
		if (!file.endsWith(".ts")) continue;
		const source = readFileSync(join(root, "type-tests", file), "utf8");
		const rewritten = source.replace(
			/from "(\.\.\/src\/[^"]+)"/g,
			(_match, specifier) => {
				const entry = entryPoints.get(specifier);
				if (!entry) {
					throw new Error(
						`type-tests/${file} imports ${specifier}, which is not a package entry point`,
					);
				}
				return `from "${entry}"`;
			},
		);
		const name = file.replace(/\.ts$/, ".mts");
		writeFileSync(join(directory, name), rewritten);
		names.push(name);
	}

	// One program per entry point, so that the Node types one entry point
	// brings in cannot hide another's need for them.
	const checks = [
		typecheck(directory, "tsconfig.json", names).then((errors) =>
			errors.replace(
				/(?:\S*[\\/])?\.tmp-published-types-[^\\/]+[\\/]([\w-]+)\.mts/g,
				"type-tests/$1.ts",
			),
		),
	];
	for (const [index, entry] of [...entryPoints.values()].entries()) {
		const name = `entry-point-${index}.mts`;
		const config = `tsconfig.entry-point-${index}.json`;
		writeFileSync(
			join(directory, name),
			`export * as entry from "${entry}";\n`,
		);
		const errors = typecheck(directory, config, [name]);
		checks.push(
			errors.then((output) =>
				output ? `${entry} alone, with no ambient types:\n${output}` : "",
			),
		);
	}
	const failures = (await Promise.all(checks)).filter(Boolean);
	if (failures.length > 0) {
		process.stderr.write(failures.join("\n"));
		process.exitCode = 1;
	} else {
		console.log(
			`Typechecked ${names.length} API test files and ${entryPoints.size} ` +
				"entry points against the published declarations",
		);
	}
} finally {
	rmSync(directory, { recursive: true, force: true });
}
