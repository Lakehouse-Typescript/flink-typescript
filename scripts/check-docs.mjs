// Typechecks the complete TypeScript and JavaScript examples in README.md and
// docs/*.md against the built package, then runs every example that the docs
// follow with a `text` block and checks that it prints exactly that output.
// An example is complete when it imports from `flink-typescript`; fragments
// that continue an earlier example are skipped. Run `npm run build` first.
import { execFileSync } from "node:child_process";
import {
	mkdirSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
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
		// Output shown after the example and before the next code block.
		const rest = text.slice(match.index + match[0].length);
		const output = rest.match(/^(?:(?!```)[\s\S])*?```text\n([\s\S]*?)\n```/);
		// The file name the prose before the example asks readers to use.
		const before = text.slice(0, match.index);
		const intro = before.slice(before.lastIndexOf("```") + 3);
		const savedAs = intro.match(/Save this as `([\w.-]+\.m?[jt]s)`/)?.[1];
		examples.push({
			file: relative(root, file),
			line,
			typescript: language === "ts" || language === "typescript",
			code,
			expectedOutput: output?.[1],
			savedAs,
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
		runExamples(examples, names);
	}
} finally {
	rmSync(directory, { recursive: true, force: true });
}

/**
 * Runs each example that shows its output and compares what it prints. The
 * examples of one page share a folder, under the file names the page gives
 * them, so a runner can import the job module saved before it.
 */
function runExamples(examples, names) {
	// Node.js strips TypeScript types by default from 22.18; earlier 22.x
	// releases need the flag.
	const stripTypes = process.features.typescript
		? []
		: ["--experimental-strip-types", "--no-warnings"];
	const folders = new Map();
	const paths = examples.map((example, index) => {
		let folder = folders.get(example.file);
		if (!folder) {
			folder = join(directory, `page-${folders.size}`);
			mkdirSync(folder);
			folders.set(example.file, folder);
		}
		const path = join(folder, example.savedAs ?? names[index]);
		writeFileSync(path, example.code);
		return path;
	});
	let ran = 0;
	for (const [index, example] of examples.entries()) {
		if (example.expectedOutput === undefined) continue;
		ran += 1;
		let actual;
		try {
			actual = execFileSync(process.execPath, [...stripTypes, paths[index]], {
				cwd: directory,
				encoding: "utf8",
				stdio: ["ignore", "pipe", "pipe"],
				timeout: 60_000,
			});
		} catch (error) {
			process.stderr.write(
				`${example.file}:${example.line}: example failed\n${error.stderr ?? error.message}\n`,
			);
			process.exitCode = 1;
			continue;
		}
		if (actual.trim() !== example.expectedOutput.trim()) {
			process.stderr.write(
				`${example.file}:${example.line}: printed output differs from the docs\n` +
					`--- printed\n${actual.trim()}\n--- documented\n${example.expectedOutput.trim()}\n`,
			);
			process.exitCode = 1;
		}
	}
	if (process.exitCode !== 1) {
		console.log(`Ran ${ran} documentation examples and matched their output`);
	}
}
