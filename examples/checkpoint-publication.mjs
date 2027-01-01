// Run `npm run demo` from the repository root.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
	link,
	mkdtemp,
	readFile,
	readdir,
	rm,
	writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import {
	FileCheckpointStorage,
	StreamExecutionEnvironment,
} from "../dist/index.js";

async function run(directory, phase) {
	const storage = new FileCheckpointStorage(join(directory, "state"));
	const env = new StreamExecutionEnvironment();
	env.enableCheckpointing(1000, { storage });
	const orders = ["order-1", "order-2"];
	let position = 0;
	let staged = [];
	env
		.fromCheckpointableSource({
			checkpointMode: "end",
			supportsRestore: true,
			async *open() {
				while (position < orders.length) yield orders[position++];
			},
			snapshotState() {
				return position;
			},
			restoreState(value) {
				position = value ?? 0;
			},
		})
		.sinkTo({
			name: "orders",
			async write(records) {
				for await (const record of records) staged.push(record.value);
			},
			prepareCheckpoint() {
				if (!staged.length) return undefined;
				const rows = staged;
				staged = [];
				return rows;
			},
			async commitCheckpoint(barrier, rows) {
				if (!rows) return;
				const target = join(
					directory,
					"orders-" + barrier.checkpointId + ".json",
				);
				const content = JSON.stringify(rows);
				const draft = target + "." + process.pid + ".tmp";
				await writeFile(draft, content, { flag: "wx" });
				if (phase === "before") process.kill(process.pid, "SIGKILL");
				// A hard link publishes a complete file only if the checkpoint ID is new.
				try {
					await link(draft, target);
				} catch (error) {
					if (error.code !== "EEXIST") throw error;
					assert.equal(await readFile(target, "utf8"), content);
				} finally {
					await rm(draft, { force: true });
				}
				if (phase === "after") process.kill(process.pid, "SIGKILL");
			},
		});
	await env.execute("orders");
	assert.equal((await storage.load("orders")).pendingSinkCommits.size, 0);
	assert.equal(position, orders.length);
}

if (process.argv[2] === "--worker") {
	await run(process.argv[3], process.argv[4]);
} else {
	const directory = await mkdtemp(join(tmpdir(), "flink-publish-"));
	try {
		for (const phase of ["before", "after", "after", "recover"]) {
			const child = spawnSync(
				process.execPath,
				[fileURLToPath(import.meta.url), "--worker", directory, phase],
				{ encoding: "utf8", timeout: 30000 },
			);
			assert.ifError(child.error);
			if (phase === "recover") assert.equal(child.status, 0, child.stderr);
			else assert.equal(child.signal, "SIGKILL", child.stderr);
			const files = (await readdir(directory)).filter((name) =>
				name.endsWith(".json"),
			);
			assert.deepEqual(files, phase === "before" ? [] : ["orders-1.json"]);
			if (files.length)
				assert.deepEqual(
					JSON.parse(await readFile(join(directory, files[0]), "utf8")),
					["order-1", "order-2"],
				);
			console.log(phase, files);
		}
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}
