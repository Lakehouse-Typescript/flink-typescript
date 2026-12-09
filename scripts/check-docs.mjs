// Typechecks the complete TypeScript and JavaScript examples in README.md and
// docs/*.md against the built package. An example is complete when it imports
// from `flink-typescript`; fragments that continue an earlier example are
// skipped. Run `npm run build` first.
import { execFileSync } from "node:child_process";
import {
	mkdtempSync,
	readdirSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { join, relative } from "node:path";

const root = new URL("..", import.meta.url).pathname;
const sources = [
	join(root, "README.md"),
	...readdirSync(join(root, "docs"))
		.filter((name) => name.endsWith(".md"))
		.map((name) => join(root, "docs", name)),
];

const fence = /^```(ts|typescript|js|javascript)\n([\s\S]*?)^```$/gm;
const examples = [];
for (const file of sources) {
	const text = readFileSync(file, "utf8");
	for (const match of text.matchAll(fence)) {
		const [, language, code] = match;
		if (!/from ['"]flink-typescript(\/[a-z]+)?['"]/.test(code)) continue;
		const line = text.slice(0, match.index).split("\n").length + 1;
		examples.push({
			file: relative(root, file),
			line,
			typescript: language === "ts" || language === "typescript",
			code,
		});
	}
}

// Self-referencing the package by name resolves through package.json
// "exports", so the examples must live inside the package directory.
const directory = mkdtempSync(join(root, ".tmp-doc-typecheck-"));
try {
	const names = examples.map((example, index) => {
		const name = `example-${index}.${example.typescript ? "mts" : "mjs"}`;
		writeFileSync(
			join(directory, name),
			`// ${example.file}:${example.line}\n${example.typescript ? "" : "// @ts-check\n"}${example.code}\nexport {};\n`,
		);
		return name;
	});
	writeFileSync(
		join(directory, "tsconfig.json"),
		JSON.stringify({
			compilerOptions: {
				target: "ES2022",
				lib: ["ES2022"],
				module: "NodeNext",
				moduleResolution: "NodeNext",
				strict: true,
				allowJs: true,
				checkJs: true,
				noImplicitAny: false,
				skipLibCheck: true,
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
	} catch (error) {
		const output = `${error.stdout ?? ""}${error.stderr ?? ""}`;
		const located = output.replace(
			/(?:\S*[\\/])?example-(\d+)\.m[tj]s\((\d+),(\d+)\)/g,
			(_, index, row, column) => {
				const example = examples[Number(index)];
				// Two header lines precede TypeScript examples, three precede JS.
				const offset = example.typescript ? 2 : 3;
				return `${example.file}:${example.line + Number(row) - 1 - offset}:${column}`;
			},
		);
		process.stderr.write(located);
		process.exitCode = 1;
	}
	if (process.exitCode !== 1) {
		console.log(`Typechecked ${examples.length} documentation examples`);
	}
} finally {
	rmSync(directory, { recursive: true, force: true });
}
