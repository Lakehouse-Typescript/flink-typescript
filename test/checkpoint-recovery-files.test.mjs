import assert from "node:assert/strict";
import { mkdir, mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import fsPromises from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { CheckpointRecoveryFiles } from "../dist/stream/checkpoint-recovery-files.js";
import { encodeCheckpointStream } from "../dist/stream/checkpoint-stream-format.js";
import { ownerFileContents } from "../dist/stream/process-owner.js";

async function writeStream(directory) {
	const entries = new Map();
	return encodeCheckpointStream(
		{
			template: { version: 1, descriptorKinds: new Map(), entries },
			sections: [
				{
					entries,
					async *read() {
						yield ["number:1", { key: 1, values: new Map() }];
					},
					close() {},
				},
			],
		},
		(bytes, digest) => writeFile(join(directory, `${digest}.bin`), bytes),
	);
}

test("recovery removes abandoned files and keeps live owners", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-recovery-files-"));
	const files = new CheckpointRecoveryFiles(directory);
	try {
		for (const name of [
			".restore-dead",
			".restore-live",
			".restore-unowned",
			"other",
		])
			await mkdir(join(directory, name));
		await writeFile(join(directory, ".restore-dead", ".owner"), '{"pid":0}');
		await writeFile(
			join(directory, ".restore-live", ".owner"),
			ownerFileContents(),
		);
		const stream = await writeStream(directory);
		const restored = await files.open(stream.bytes, stream.parts);
		await files.open(stream.bytes, stream.parts);
		assert.equal(restored.entries.size, 1);
		const names = await readdir(directory);
		assert.ok(!names.includes(".restore-dead"));
		for (const name of [".restore-live", ".restore-unowned", "other"])
			assert.ok(names.includes(name));
	} finally {
		await files.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("recovery copies parts when links are unavailable and checks their digest", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-recovery-copy-"));
	const files = new CheckpointRecoveryFiles(directory);
	const link = fsPromises.link;
	try {
		const stream = await writeStream(directory);
		fsPromises.link = async () => {
			throw Object.assign(new Error("link unavailable"), { code: "EXDEV" });
		};
		syncBuiltinESMExports();
		const restored = await files.open(stream.bytes, stream.parts);
		const restoreDirectory = (await readdir(directory)).find((name) =>
			name.startsWith(".restore-"),
		);
		await writeFile(
			join(directory, restoreDirectory, stream.parts[0]),
			"corrupted",
		);
		assert.throws(() => restored.entries, /Invalid checkpoint part digest/u);
		const unread = await files.open(stream.bytes, stream.parts);
		await files.close();
		assert.throws(
			() => unread.entries,
			/Checkpoint recovery files are closed/u,
		);
		await assert.rejects(
			files.open(stream.bytes, stream.parts),
			/Checkpoint recovery files are closed/u,
		);
	} finally {
		fsPromises.link = link;
		syncBuiltinESMExports();
		await files.close();
		await rm(directory, { recursive: true, force: true });
	}
});

test("recovery reports missing parts and releases its files", async () => {
	const directory = await mkdtemp(join(tmpdir(), "flink-recovery-missing-"));
	const files = new CheckpointRecoveryFiles(directory);
	try {
		const stream = await writeStream(directory);
		await rm(join(directory, `${stream.parts[0]}.bin`));
		await assert.rejects(files.open(stream.bytes, stream.parts), {
			code: "ENOENT",
		});
		await files.close();
		assert.ok(
			!(await readdir(directory)).some((name) => name.startsWith(".restore-")),
		);
	} finally {
		await files.close();
		await rm(directory, { recursive: true, force: true });
	}
});
