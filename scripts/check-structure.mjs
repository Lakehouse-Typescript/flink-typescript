// Checks two structural rules of the source in src/:
//
// 1. No value-level import cycles. An edge is a static import or re-export of
//    another src module that is kept at runtime. `import type`, `export type`
//    and declarations whose every specifier is `type` are erased (the project
//    compiles with verbatimModuleSyntax), so they are not edges. Dynamic
//    import() calls load lazily and are not edges either.
// 2. No function longer than 150 lines: function declarations and
//    expressions, arrow functions, methods, constructors and accessors,
//    counted from their first token to their last, comments inside included.
//
// Usage: node scripts/check-structure.mjs [--verbose]
//
// --verbose also prints the import edge count and the longest functions.

import { readdirSync, readFileSync } from "node:fs";
import { dirname, join, relative, resolve, sep } from "node:path";
import ts from "typescript";

const sourceRoot = "src";
const maxFunctionLines = 150;
const verbose = process.argv.includes("--verbose");

/**
 * Functions allowed to exceed maxFunctionLines, by "file:name", with the
 * length they may not grow past. Keep this empty: split a long function
 * instead of adding it here.
 */
const longFunctionAllowList = new Map([]);

/**
 * Import cycles allowed to remain, as sorted lists of the modules in each
 * strongly connected group. Keep this empty.
 */
const cycleAllowList = [];

const files = sourceFiles(sourceRoot);
const sources = new Map(
	files.map((file) => [
		file,
		ts.createSourceFile(
			file,
			readFileSync(file, "utf8"),
			ts.ScriptTarget.Latest,
			true,
			ts.ScriptKind.TS,
		),
	]),
);

const failures = [];
checkImportCycles();
checkFunctionLengths();

if (failures.length > 0) {
	console.error("Structure check failed:");
	for (const failure of failures) console.error(`  ${failure}`);
	process.exit(1);
}
console.log(
	`Structure: ${files.length} modules have no value import cycles and no function over ${maxFunctionLines} lines.`,
);

function checkImportCycles() {
	const graph = new Map();
	for (const [file, source] of sources) {
		graph.set(file, valueImports(file, source));
	}
	if (verbose) {
		const edges = [...graph.values()].reduce((sum, set) => sum + set.size, 0);
		console.log(`${graph.size} modules, ${edges} value import edges`);
	}
	const allowed = new Set(cycleAllowList.map((group) => group.join(" ")));
	for (const component of stronglyConnectedComponents(graph)) {
		const selfImport =
			component.length === 1 && graph.get(component[0]).has(component[0]);
		if (component.length === 1 && !selfImport) continue;
		const key = component.toSorted().join(" ");
		if (allowed.has(key)) {
			allowed.delete(key);
			continue;
		}
		const cycle = findCycle(graph, new Set(component), component[0]);
		failures.push(`import cycle: ${cycle.join(" -> ")}`);
	}
	for (const key of allowed) {
		failures.push(`allowed import cycle no longer exists: ${key}`);
	}
}

/** Returns the src modules `source` imports or re-exports at runtime. */
function valueImports(file, source) {
	const imports = new Set();
	for (const statement of source.statements) {
		const specifier = valueModuleSpecifier(statement);
		if (specifier === undefined || !specifier.startsWith(".")) continue;
		const target = toPosix(
			relative(".", resolve(dirname(file), specifier.replace(/\.js$/u, ".ts"))),
		);
		if (!sources.has(target)) {
			failures.push(
				`${file}: imports ${specifier}, which is not in ${sourceRoot}/`,
			);
			continue;
		}
		imports.add(target);
	}
	return imports;
}

/**
 * Returns the module specifier of an import or re-export that survives
 * compilation, or undefined for anything erased or not an import.
 */
function valueModuleSpecifier(statement) {
	if (ts.isImportDeclaration(statement)) {
		const clause = statement.importClause;
		if (clause?.isTypeOnly) return undefined;
		const bindings = clause?.namedBindings;
		if (
			clause &&
			!clause.name &&
			bindings &&
			ts.isNamedImports(bindings) &&
			bindings.elements.length > 0 &&
			bindings.elements.every((element) => element.isTypeOnly)
		) {
			return undefined;
		}
		return stringLiteral(statement.moduleSpecifier);
	}
	if (ts.isExportDeclaration(statement) && statement.moduleSpecifier) {
		if (statement.isTypeOnly) return undefined;
		const clause = statement.exportClause;
		if (
			clause &&
			ts.isNamedExports(clause) &&
			clause.elements.length > 0 &&
			clause.elements.every((element) => element.isTypeOnly)
		) {
			return undefined;
		}
		return stringLiteral(statement.moduleSpecifier);
	}
	if (
		ts.isImportEqualsDeclaration(statement) &&
		!statement.isTypeOnly &&
		ts.isExternalModuleReference(statement.moduleReference)
	) {
		return stringLiteral(statement.moduleReference.expression);
	}
	return undefined;
}

function stringLiteral(node) {
	return node && ts.isStringLiteral(node) ? node.text : undefined;
}

/** Tarjan's algorithm; returns the strongly connected components. */
function stronglyConnectedComponents(graph) {
	const indexes = new Map();
	const lowLinks = new Map();
	const stack = [];
	const onStack = new Set();
	const components = [];
	let nextIndex = 0;
	const visit = (node) => {
		indexes.set(node, nextIndex);
		lowLinks.set(node, nextIndex);
		nextIndex += 1;
		stack.push(node);
		onStack.add(node);
		for (const next of graph.get(node)) {
			if (!indexes.has(next)) {
				visit(next);
				lowLinks.set(node, Math.min(lowLinks.get(node), lowLinks.get(next)));
			} else if (onStack.has(next)) {
				lowLinks.set(node, Math.min(lowLinks.get(node), indexes.get(next)));
			}
		}
		if (lowLinks.get(node) === indexes.get(node)) {
			const component = [];
			let member;
			do {
				member = stack.pop();
				onStack.delete(member);
				component.push(member);
			} while (member !== node);
			components.push(component);
		}
	};
	for (const node of [...graph.keys()].sort()) {
		if (!indexes.has(node)) visit(node);
	}
	return components;
}

/** Returns one cycle through `start` inside `members`, for the message. */
function findCycle(graph, members, start) {
	const previous = new Map([[start, undefined]]);
	const queue = [start];
	while (queue.length > 0) {
		const node = queue.shift();
		for (const next of [...graph.get(node)].sort()) {
			if (!members.has(next)) continue;
			if (next === start) {
				const path = [start];
				for (let at = node; at !== start; at = previous.get(at)) {
					path.splice(1, 0, at);
				}
				return [...path, start];
			}
			if (!previous.has(next)) {
				previous.set(next, node);
				queue.push(next);
			}
		}
	}
	return [...members, start];
}

function checkFunctionLengths() {
	const allowed = new Map(longFunctionAllowList);
	const measured = [];
	for (const [file, source] of sources) {
		const visit = (node) => {
			if (isMeasuredFunction(node)) {
				const lines = lineSpan(source, node);
				if (verbose) measured.push([lines, `${file}:${functionName(node)}`]);
				if (lines > maxFunctionLines) {
					const key = `${file}:${functionName(node)}`;
					const limit = allowed.get(key);
					if (limit === undefined || lines > limit) {
						const line =
							source.getLineAndCharacterOfPosition(node.getStart(source)).line +
							1;
						failures.push(
							`${file}:${line}: ${functionName(node)} is ${lines} lines, over the ${limit ?? maxFunctionLines}-line limit`,
						);
					}
					allowed.delete(key);
				}
			}
			ts.forEachChild(node, visit);
		};
		visit(source);
	}
	if (verbose) {
		console.log(`${measured.length} functions; the longest:`);
		for (const [lines, name] of measured
			.toSorted((a, b) => b[0] - a[0])
			.slice(0, 10)) {
			console.log(`  ${lines} ${name}`);
		}
	}
	for (const key of allowed.keys()) {
		failures.push(
			`${key}: is allowed to exceed ${maxFunctionLines} lines but no longer does; remove it from the allow-list`,
		);
	}
}

function isMeasuredFunction(node) {
	return (
		(ts.isFunctionDeclaration(node) ||
			ts.isFunctionExpression(node) ||
			ts.isArrowFunction(node) ||
			ts.isMethodDeclaration(node) ||
			ts.isConstructorDeclaration(node) ||
			ts.isGetAccessorDeclaration(node) ||
			ts.isSetAccessorDeclaration(node)) &&
		node.body !== undefined
	);
}

function lineSpan(source, node) {
	const start = source.getLineAndCharacterOfPosition(node.getStart(source));
	const end = source.getLineAndCharacterOfPosition(node.getEnd());
	return end.line - start.line + 1;
}

/** Names a function for messages and the allow-list. */
function functionName(node) {
	const own = node.name && ts.isIdentifier(node.name) ? node.name.text : "";
	if (ts.isConstructorDeclaration(node)) {
		return `${className(node.parent)}.constructor`;
	}
	if (
		ts.isMethodDeclaration(node) ||
		ts.isGetAccessorDeclaration(node) ||
		ts.isSetAccessorDeclaration(node)
	) {
		const name = node.name ? node.name.getText() : "<method>";
		return ts.isClassLike(node.parent)
			? `${className(node.parent)}.${name}`
			: name;
	}
	if (own) return own;
	const parent = node.parent;
	if (ts.isVariableDeclaration(parent) && ts.isIdentifier(parent.name)) {
		return parent.name.text;
	}
	if (ts.isPropertyAssignment(parent) || ts.isPropertyDeclaration(parent)) {
		return parent.name.getText();
	}
	const line =
		node.getSourceFile().getLineAndCharacterOfPosition(node.getStart()).line +
		1;
	return `<anonymous at line ${line}>`;
}

function className(node) {
	return node.name?.text ?? "<class>";
}

function sourceFiles(directory) {
	return readdirSync(directory, { recursive: true })
		.map((file) => toPosix(join(directory, String(file))))
		.filter((file) => file.endsWith(".ts") && !file.endsWith(".d.ts"))
		.sort();
}

function toPosix(path) {
	return path.split(sep).join("/");
}
