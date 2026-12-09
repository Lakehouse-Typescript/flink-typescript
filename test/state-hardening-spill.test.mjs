import assert from "node:assert/strict";
import {
	mkdir,
	mkdtemp,
	readdir,
	readFile,
	rm,
	writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { FileSpillStateBackend } from "../dist/index.js";
import {
	currentProcessIdentity,
	isOwnerProcessAlive,
	parseProcessOwner,
} from "../dist/stream/process-owner.js";

async function withTempDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-spill-hardening-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("file spill backend removes execution directories of exited processes", async () => {
	await withTempDirectory(async (directory) => {
		const digest = (character) => character.repeat(64);
		const abandoned = join(directory, digest("a"));
		const live = join(directory, digest("b"));
		const starting = join(directory, digest("c"));
		const unrelated = join(directory, "keep-me");
		for (const path of [abandoned, live, starting, unrelated]) {
			await mkdir(join(path, "store"), { recursive: true });
		}
		await writeFile(
			join(abandoned, ".owner"),
			JSON.stringify({ pid: 2_147_483_647 }),
		);
		await writeFile(
			join(live, ".owner"),
			JSON.stringify(currentProcessIdentity()),
		);

		const backend = new FileSpillStateBackend({ directory });
		const scope = {
			jobName: "spill-cleanup",
			executionId: "spill-cleanup-1",
			operatorId: 1,
			storeName: "keyed",
		};
		backend.createStateStorage(scope).write("key", "state", 1);
		const entries = await readdir(directory);
		assert.equal(entries.includes(digest("a")), false);
		for (const kept of [digest("b"), digest("c"), "keep-me"]) {
			assert.ok(entries.includes(kept), kept);
		}
		// The new execution directory names its owner.
		const owned = entries.filter(
			(entry) => /^[a-f0-9]{64}$/u.test(entry) && entry !== digest("b"),
		);
		const owners = await Promise.all(
			owned.map((entry) =>
				readFile(join(directory, entry, ".owner"), "utf8").catch(() => ""),
			),
		);
		assert.ok(
			owners.some((owner) => isOwnerProcessAlive(parseProcessOwner(owner))),
		);
		backend.cleanupExecution("spill-cleanup-1");

		await rm(directory, { recursive: true });
		const missingDirectory = new FileSpillStateBackend({ directory });
		missingDirectory.createStateStorage(scope).write("key", "state", 2);
		missingDirectory.cleanupExecution("spill-cleanup-1");
	});
});

test("file spill backend rejects a second live store for one scope", async () => {
	await withTempDirectory(async (directory) => {
		const scope = {
			jobName: "shared-scope",
			executionId: "shared-scope-1",
			operatorId: 2,
			subtaskIndex: 0,
			workerIndex: 1,
			storeName: "keyed-state",
		};
		const first = new FileSpillStateBackend({ directory }).createStateStorage(
			scope,
		);
		first.write("key", "count", 5);
		const backend = new FileSpillStateBackend({ directory });
		const second = backend.createStateStorage(scope);
		const reopened =
			/opened again; two live operators must not share one state scope/u;
		assert.throws(() => first.read("key", "count"), reopened);
		assert.throws(() => first.write("key", "count", 6), reopened);
		assert.throws(() => first.mapState.size("key", "map"), reopened);
		assert.throws(
			() => first.read("key", "count"),
			/job shared-scope operator 2 subtask 0 worker 1 store keyed-state/u,
		);
		// The new owner starts empty and keeps working.
		second.write("key", "count", 1);
		assert.equal(second.read("key", "count"), 1);

		backend.cleanupExecution("shared-scope-1");
		assert.throws(() => second.read("key", "count"), /was closed/u);
		const restarted = backend.createStateStorage(scope);
		restarted.write("key", "count", 2);
		assert.equal(restarted.read("key", "count"), 2);
		backend.cleanupExecution("shared-scope-1");
	});
});
