import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const declarations = (file) =>
	readFile(new URL(`../dist/stream/${file}.d.ts`, import.meta.url), "utf8");

/**
 * Asserts that class `name` can be created only by the library: the build
 * declares its internal constructor `protected` and without parameters.
 */
function assertNoPublicConstructor(declaration, name) {
	assert.doesNotMatch(
		declaration,
		/^\s+(?:public\s+)?constructor\(/mu,
		`${name} constructor`,
	);
	assert.match(
		declaration,
		/^\s+protected constructor\(\);$/mu,
		`${name} constructor`,
	);
}

/** The declaration of class `name` in `source`, whatever its type parameters. */
function classDeclaration(source, name) {
	const match = new RegExp(`^export declare class ${name}\\b`, "mu").exec(
		source,
	);
	assert.ok(match, `${name} is declared`);
	const end = source.indexOf("\n}", match.index);
	return source.slice(match.index, end);
}

test("published declarations leave out the graph-building methods", async () => {
	const environment = await declarations("execution-environment");
	for (const name of [
		"stream",
		"addTransform",
		"addTwoInputTransform",
		"setNodeParallelism",
		"setNodeMaxParallelism",
		"markNodeKeyedStateful",
		"setSinkParallelism",
		"setNodeUid",
		"addUnion",
		"registerSink",
	]) {
		assert.doesNotMatch(
			environment,
			new RegExp(`^\\s+${name}[<(]`, "mu"),
			`${name} is internal`,
		);
	}
	assert.match(environment, /^\s+fromSource<T>\(/mu);
	assert.match(environment, /^\s+execute\(/mu);
});

test("published stream classes have no public constructors or graph fields", async () => {
	const dataStream = await declarations("data-stream");
	for (const [file, name] of [
		["data-stream", "DataStream"],
		["keyed-stream", "KeyedStream"],
		["data-stream", "BroadcastStream"],
	]) {
		assertNoPublicConstructor(
			classDeclaration(await declarations(file), name),
			name,
		);
	}
	assert.doesNotMatch(
		classDeclaration(dataStream, "DataStream"),
		/readonly (environment|nodeId|inputPartitioner|parallelismTargets)\b/u,
	);
});

test("published join and pattern streams have no public constructors", async () => {
	for (const [file, name] of [
		["window-join", "JoinedStreams"],
		["window-join", "CoGroupedStreams"],
		["cep", "PatternStream"],
	]) {
		assertNoPublicConstructor(
			classDeclaration(await declarations(file), name),
			name,
		);
	}
});

/** The declaration of interface `name` in `source`. */
function interfaceDeclaration(source, name) {
	const match = new RegExp(`^export interface ${name}\\b`, "mu").exec(source);
	assert.ok(match, `${name} is declared`);
	const end = source.indexOf("\n}", match.index);
	return source.slice(match.index, end);
}

test("published source contexts leave out the runtime's hooks", async () => {
	const context = interfaceDeclaration(
		await declarations("types"),
		"SourceContext",
	);
	for (const name of [
		"createStateValueStorage",
		"sourceReaderControl",
		"watermarkAlignment",
	]) {
		assert.doesNotMatch(
			context,
			new RegExp(`^\\s+readonly ${name}\\b`, "mu"),
			`${name} is internal`,
		);
	}
	// Sources may read the worker they run on, as the Iceberg sources do.
	assert.match(context, /^\s+readonly workerRuntime\?:/mu);
});

test("published declarations reference Node's types for every entry point", async () => {
	// The declarations use AbortSignal and other Node types, so they bring
	// @types/node into a consumer's program, even one with `types: []`.
	const reference = /^\/\/\/ <reference types="node" preserve="true" \/>$/mu;
	const entry = (path) =>
		readFile(new URL(`../dist/${path}.d.ts`, import.meta.url), "utf8");
	assert.match(await entry("index"), reference);
	assert.match(await entry("worker"), reference);
	// The Iceberg entry point gets it through the shared stream types.
	assert.match(await declarations("types"), reference);
	assert.match(
		await entry("iceberg/sources"),
		/from "\.\.\/stream\/types\.js"/u,
	);
});

test("the data stream module does not re-export runtime helpers", async () => {
	const dataStream = await declarations("data-stream");
	for (const name of [
		"parallelKeyedOperator",
		"rescaleKeyedCountWindowState",
		"rescaleKeyedReduceState",
		"rescaleWindowState",
	]) {
		assert.doesNotMatch(dataStream, new RegExp(`\\b${name}\\b`, "u"), name);
	}
});
