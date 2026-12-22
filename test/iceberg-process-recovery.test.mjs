import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { FileCheckpointStorage } from "../dist/index.js";

let localTableModule;
const rowCount = Number(process.env.FLINK_ICEBERG_RECOVERY_ROWS ?? 12);
if (!Number.isSafeInteger(rowCount) || rowCount < 1 || rowCount > 2_000_000) {
	throw new RangeError("Recovery row count must be between 1 and 2000000");
}
const workerTimeout = Math.min(1_800_000, 45_000 + rowCount * 2);
try {
	localTableModule = await import("iceberg-typescript/table");
} catch (error) {
	if (error?.code !== "ERR_MODULE_NOT_FOUND") throw error;
}

function runWorker(directory, mode, expectedMessage) {
	return new Promise((resolve, reject) => {
		const child = fork(
			new URL("./fixtures/iceberg-checkpoint-crash.mjs", import.meta.url),
			[directory, mode],
			{
				stdio: ["ignore", "pipe", "pipe", "ipc"],
			},
		);
		let output = "";
		let message;
		const timer = setTimeout(() => {
			child.kill("SIGKILL");
			reject(new Error(`Worker timed out in ${mode}. ${output}`));
		}, workerTimeout);
		for (const stream of [child.stdout, child.stderr]) {
			stream.on("data", (chunk) => {
				output += chunk.toString();
			});
		}
		child.on("message", (value) => {
			if (value?.type !== expectedMessage) return;
			message = value;
			if (expectedMessage === "crash-point") child.kill("SIGKILL");
		});
		child.on("error", (error) => {
			clearTimeout(timer);
			reject(error);
		});
		child.on("exit", (code, signal) => {
			clearTimeout(timer);
			if (!message || (expectedMessage === "completed" && code !== 0)) {
				reject(
					new Error(
						`Worker exited in ${mode} with ${code ?? signal}. ${output}`,
					),
				);
			} else {
				resolve({ message, signal });
			}
		});
	});
}

async function checkTable(directory, expectedCount) {
	const table = await localTableModule.LocalTable.open(
		join(directory, "table"),
	);
	const seen = new Uint8Array(Math.ceil(rowCount / 8));
	let count = 0;
	for await (const { id } of table.scan()) {
		assert.equal(typeof id, "bigint");
		assert.ok(id >= 1n && id <= BigInt(rowCount));
		const index = Number(id - 1n);
		const byte = Math.floor(index / 8);
		const bit = 1 << (index % 8);
		assert.equal(seen[byte] & bit, 0, `Duplicate ID ${id}`);
		seen[byte] |= bit;
		count++;
	}
	assert.equal(count, expectedCount);
}

for (const mode of ["before-publish", "after-publish"]) {
	test(`recovers a killed Iceberg writer ${mode}`, {
		skip: localTableModule === undefined,
		timeout: 2 * workerTimeout + 600_000,
	}, async () => {
		const directory = await mkdtemp(join(tmpdir(), "flink-iceberg-process-"));
		try {
			await localTableModule.LocalTable.create(
				join(directory, "table"),
				{
					type: "struct",
					"schema-id": 0,
					fields: [{ id: 1, name: "id", type: "long", required: true }],
				},
				{ formatVersion: 2 },
			);
			const stopped = await runWorker(directory, mode, "crash-point");
			assert.equal(stopped.signal, "SIGKILL");
			const storage = new FileCheckpointStorage(join(directory, "checkpoints"));
			const prepared = await storage.load("process-recovery");
			assert.ok(prepared?.pendingSinkCommits.size);
			await checkTable(directory, mode === "before-publish" ? 0 : rowCount);

			const resumed = await runWorker(directory, "resume", "completed");
			assert.equal(resumed.message.records, String(rowCount));
			await checkTable(directory, rowCount);
			assert.equal(
				(await storage.load("process-recovery"))?.pendingSinkCommits.size,
				0,
			);
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
}
