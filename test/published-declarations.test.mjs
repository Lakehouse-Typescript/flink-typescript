import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

const declarations = (file) =>
	readFile(new URL(`../dist/stream/${file}.d.ts`, import.meta.url), "utf8");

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
	const body = (name) => {
		const start = dataStream.indexOf(`export declare class ${name}`);
		assert.notEqual(start, -1, `${name} is declared`);
		const end = dataStream.indexOf("\nexport ", start + 1);
		return dataStream.slice(start, end === -1 ? undefined : end);
	};
	for (const name of ["DataStream<T>", "KeyedStream<K, T>"]) {
		assert.doesNotMatch(body(name), /constructor\(/u, `${name} constructor`);
	}
	assert.doesNotMatch(
		body("DataStream<T>"),
		/readonly (environment|nodeId|inputPartitioner|parallelismTargets)\b/u,
	);
});
