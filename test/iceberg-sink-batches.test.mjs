import assert from "node:assert/strict";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	CheckpointBatchBuffer,
	checkpointWriterBatches,
} from "../dist/iceberg/sink-batches.js";

async function withDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "iceberg-sink-batches-"));
	try {
		return await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

async function collect(rows) {
	const values = [];
	for await (const row of rows) values.push(row);
	return values;
}

test("a checkpoint batch cannot be appended to or taken after it was taken", async () => {
	await withDirectory(async (directory) => {
		const batch = new CheckpointBatchBuffer(4, 1, directory);
		await batch.append({ id: 1 });
		assert.deepEqual(await batch.take(), {
			kind: "memory",
			rows: [{ id: 1 }],
			recordCount: 1,
		});
		await assert.rejects(batch.append({ id: 2 }), /already been prepared/u);
		await assert.rejects(batch.take(), /already been prepared/u);
		await batch.dispose();
	});
});

test("spilled checkpoint rows read back per writer and are removed on dispose", async () => {
	await withDirectory(async (directory) => {
		const batch = new CheckpointBatchBuffer(1, 2, directory);
		const rows = Array.from({ length: 6 }, (_, id) => ({ id, name: `r${id}` }));
		for (const row of rows) await batch.append(row);
		assert.equal(batch.size, 6);
		const taken = await batch.take();
		assert.equal(taken.kind, "spilled");
		assert.equal(taken.recordCount, 6);
		const writers = checkpointWriterBatches(taken, 2);
		const read = [];
		for (const writer of writers) {
			assert.equal(writer.hashFormatVersion, 4);
			const writerRows = await collect(writer.rows());
			assert.equal(writerRows.length, writer.rowCount);
			read.push(...writerRows);
		}
		assert.deepEqual(
			read.toSorted((a, b) => a.id - b.id),
			rows,
		);
		await batch.dispose();
		assert.deepEqual(await readdir(directory), []);
	});
});

test("reading a truncated spill file fails instead of dropping the last row", async () => {
	await withDirectory(async (directory) => {
		const batch = new CheckpointBatchBuffer(0, 1, directory);
		await batch.append({ id: 1 });
		await batch.append({ id: 2 });
		const taken = await batch.take();
		const [writer] = checkpointWriterBatches(taken, 1);
		const path = taken.writers[0].path;
		const bytes = await readFile(path);
		await writeFile(path, bytes.subarray(0, bytes.length - 1));
		await assert.rejects(
			collect(writer.rows()),
			/spill ended with an incomplete row/u,
		);
		await batch.dispose();
	});
});
