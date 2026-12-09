// `stripInternal` removes a constructor marked `@internal` from the
// declarations, and a class without one gets an implicit public constructor
// that takes no arguments. Consumers could then write `new DataStream()`,
// which compiles and fails at run time. After `tsc`, this gives each such
// class `protected constructor();` in its .d.ts, so `new` fails to compile
// while subclasses in the declarations stay valid. Run by `npm run build`.
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import ts from "typescript";

const root = fileURLToPath(new URL("..", import.meta.url));
const source = join(root, "src");
const output = join(root, "dist");

function* typeScriptFiles(directory) {
	for (const entry of readdirSync(directory, { withFileTypes: true })) {
		const path = join(directory, entry.name);
		if (entry.isDirectory()) yield* typeScriptFiles(path);
		else if (entry.name.endsWith(".ts") && !entry.name.endsWith(".d.ts"))
			yield path;
	}
}

function parse(path) {
	return ts.createSourceFile(
		path,
		readFileSync(path, "utf8"),
		ts.ScriptTarget.Latest,
		true,
	);
}

function classes(file) {
	return file.statements.filter(ts.isClassDeclaration);
}

let sealed = 0;
for (const path of typeScriptFiles(source)) {
	const internal = classes(parse(path))
		.filter((node) =>
			node.members.some(
				(member) =>
					ts.isConstructorDeclaration(member) &&
					ts
						.getJSDocTags(member)
						.some((tag) => tag.tagName.text === "internal"),
			),
		)
		.map((node) => node.name?.text);
	if (internal.length === 0) continue;
	const declarationPath = join(
		output,
		relative(source, path).replace(/\.ts$/u, ".d.ts"),
	);
	const declarations = parse(declarationPath);
	const insertions = [];
	for (const name of internal) {
		const node = classes(declarations).find(
			(candidate) => candidate.name?.text === name,
		);
		if (!node) {
			// A class that is not exported has no declaration to seal.
			continue;
		}
		if (node.members.some(ts.isConstructorDeclaration)) continue;
		insertions.push(node.members.pos);
	}
	if (insertions.length === 0) continue;
	let text = declarations.text;
	for (const position of insertions.sort((a, b) => b - a)) {
		text = `${text.slice(0, position)}\n    protected constructor();${text.slice(position)}`;
	}
	writeFileSync(declarationPath, text);
	sealed += insertions.length;
}
console.log(`Sealed ${sealed} internal constructors in the declarations`);
