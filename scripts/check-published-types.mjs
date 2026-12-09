// Compiles the compile-time API tests in type-tests/ against the built
// package's declaration files, as a user would import them, rather than
// against src/. Library checking stays on, so errors inside the published
// .d.ts files fail too. Run `npm run build` first.
import { execFileSync } from "node:child_process";
import {
	mkdtempSync,
	readdirSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const entryPoints = new Map([
	["../src/index.js", "flink-typescript"],
	["../src/iceberg/index.js", "flink-typescript/iceberg"],
	["../src/worker.js", "flink-typescript/worker"],
]);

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
	writeFileSync(
		join(directory, "tsconfig.json"),
		JSON.stringify({
			compilerOptions: {
				target: "ES2022",
				lib: ["ES2022"],
				module: "NodeNext",
				moduleResolution: "NodeNext",
				strict: true,
				exactOptionalPropertyTypes: true,
				noUncheckedIndexedAccess: true,
				skipLibCheck: false,
				noEmit: true,
				types: ["node"],
				typeRoots: [join(root, "node_modules/@types")],
			},
			files: names,
		}),
	);
	try {
		execFileSync(
			process.execPath,
			[join(root, "node_modules/typescript/bin/tsc"), "-p", directory],
			{ stdio: "pipe", encoding: "utf8" },
		);
		console.log(
			`Typechecked ${names.length} API test files against the published declarations`,
		);
	} catch (error) {
		process.stderr.write(
			`${error.stdout ?? ""}${error.stderr ?? ""}`.replace(
				/(?:\S*[\\/])?\.tmp-published-types-[^\\/]+[\\/]([\w-]+)\.mts/g,
				"type-tests/$1.ts",
			),
		);
		process.exitCode = 1;
	}
} finally {
	rmSync(directory, { recursive: true, force: true });
}
