import assert from "node:assert/strict";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	CheckpointBatchBuffer,
	checkpointWriterBatches,
} from "../dist/iceberg/sink-batches.js";
import {
	hashBatch,
	serializeCheckpointRow,
	stableSerialize,
} from "../dist/iceberg/sink-rows.js";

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

test("spill headers split across reads preserve adjacent rows", async () => {
	await withDirectory(async (directory) => {
		for (const tail of [0, 1, 2, 3, 4]) {
			const batch = new CheckpointBatchBuffer(0, 1, directory);
			const first = { payload: "a".repeat(65_536) };
			const overhead =
				serializeCheckpointRow(first).length - first.payload.length;
			first.payload = first.payload.slice(0, 65_536 - tail - 4 - overhead);
			const rows = [
				first,
				{ payload: "b".repeat(300_000) },
				{ payload: "end" },
			];
			for (const row of rows) await batch.append(row);
			const [writer] = checkpointWriterBatches(await batch.take(), 1);
			assert.deepEqual(await collect(writer.rows()), rows);
			await batch.dispose();
		}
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
		const nextHeader = 4 + bytes.readUInt32BE(0);
		for (const end of [
			nextHeader + 1,
			nextHeader + 3,
			nextHeader + 4,
			bytes.length - 1,
		]) {
			await writeFile(path, bytes.subarray(0, end));
			await assert.rejects(
				collect(writer.rows()),
				/spill ended with an incomplete row/u,
			);
		}
		await batch.dispose();
	});
});

test("large spilled rows are reassembled across file chunks", async () => {
	await withDirectory(async (directory) => {
		const row = { id: 1, payload: "x".repeat(100_000) };
		const batch = new CheckpointBatchBuffer(0, 1, directory);
		await batch.append(row);
		const taken = await batch.take();
		const [writer] = checkpointWriterBatches(taken, 1);

		assert.deepEqual(await collect(writer.rows()), [row]);
		await batch.dispose();
	});
});

test("checkpoint row hashes stay ordered and validate empty or aborted batches", async () => {
	const rows = [{ id: 1 }, { id: 2 }];
	for (const formatVersion of [3, 4]) {
		const first = await hashBatch(
			rows,
			formatVersion,
			new AbortController().signal,
		);
		const reversed = await hashBatch(
			[...rows].reverse(),
			formatVersion,
			new AbortController().signal,
		);
		assert.deepEqual(reversed, first);
	}
	await assert.rejects(
		hashBatch([], 4, new AbortController().signal),
		/at least one row/u,
	);

	const controller = new AbortController();
	const failure = new Error("hash cancelled");
	controller.abort(failure);
	await assert.rejects(
		hashBatch(rows, 3, controller.signal),
		(error) => error === failure,
	);
	await assert.rejects(
		hashBatch(rows, 4, controller.signal),
		(error) => error === failure,
	);

	const nullPrototype = Object.create(null);
	const customPrototype = Object.create(Object.create(null));
	assert.notEqual(stableSerialize(nullPrototype), stableSerialize({}));
	assert.equal(stableSerialize(customPrototype), stableSerialize({}));
	assert.throws(
		() => stableSerialize(Symbol("unsupported")),
		/cannot contain symbol/u,
	);
});
