import assert from "node:assert/strict";
import fs from "node:fs/promises";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { hostname, tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	acquireCheckpointChunkWriter,
	acquireCheckpointSaveLock,
	tryAcquireChunkCleanupLock,
} from "../dist/stream/checkpoint-locks.js";
import {
	isOwnerProcessAlive,
	ownerFileContents,
	parseProcessOwner,
	removeStaleOwnerFile,
} from "../dist/stream/process-owner.js";

/** A PID that no process on this host has. */
const exitedPid = 2_147_483_647;
const otherHost = `not-${hostname()}`;

async function withTempDirectory(run) {
	const directory = await mkdtemp(join(tmpdir(), "flink-ts-lock-hosts-"));
	try {
		await run(directory);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("lock and owner files record the host that wrote them", () => {
	const contents = ownerFileContents();
	assert.equal(JSON.parse(contents).host, hostname());
	assert.equal(parseProcessOwner(contents).host, hostname());
	assert.equal(isOwnerProcessAlive(parseProcessOwner(contents)), true);
});

test("a lock written on another host is never removed by a local PID check", async () => {
	await withTempDirectory(async (directory) => {
		const lockPath = join(directory, "job.checkpoint.save-lock");
		const remoteLock = JSON.stringify({
			pid: exitedPid,
			host: otherHost,
			token: "remote",
		});
		await writeFile(lockPath, remoteLock);
		assert.equal(isOwnerProcessAlive(parseProcessOwner(remoteLock)), true);
		assert.equal(await removeStaleOwnerFile(lockPath), false);
		assert.equal(await readFile(lockPath, "utf8"), remoteLock);

		// The same lock left on this host by an exited process is stale, and
		// so is one from a version that did not record the host.
		await writeFile(
			lockPath,
			JSON.stringify({ pid: exitedPid, host: hostname() }),
		);
		assert.equal(await removeStaleOwnerFile(lockPath), true);
		await writeFile(lockPath, JSON.stringify({ pid: exitedPid }));
		assert.equal(await removeStaleOwnerFile(lockPath), true);
	});
});

/** Run `wait` with a clock on which every check after the first is a minute later. */
async function afterLockWaitExpires(wait) {
	const realNow = Date.now;
	let calls = 0;
	Date.now = () => realNow() + (calls++ === 0 ? 0 : 61_000);
	try {
		return await wait();
	} finally {
		Date.now = realNow;
	}
}

test("a checkpoint save waits for a lock held on another host and names its holder", async () => {
	await withTempDirectory(async (directory) => {
		const lockPath = join(directory, "shared.checkpoint.save-lock");
		await writeFile(
			lockPath,
			JSON.stringify({ pid: exitedPid, host: otherHost, token: "remote" }),
		);
		await assert.rejects(
			afterLockWaitExpires(() => acquireCheckpointSaveLock(lockPath)),
			(error) => {
				assert.equal(
					error.message,
					`Timed out waiting for checkpoint save lock ${lockPath}, held by ` +
						`process ${exitedPid} on host ${otherHost}; if that process has ` +
						"stopped, delete the lock file",
				);
				return true;
			},
		);
		assert.equal(
			await readFile(lockPath, "utf8"),
			JSON.stringify({ pid: exitedPid, host: otherHost, token: "remote" }),
		);
	});
});

test("a save waits for a lock without a host from a live local process", async () => {
	await withTempDirectory(async (directory) => {
		const lockPath = join(directory, "legacy.checkpoint.save-lock");
		// Written by a version that did not record hosts, for this process.
		const { host: _host, ...legacy } = JSON.parse(ownerFileContents());
		await writeFile(lockPath, JSON.stringify(legacy));
		await assert.rejects(
			afterLockWaitExpires(() => acquireCheckpointSaveLock(lockPath)),
			(error) => {
				assert.equal(
					error.message,
					`Timed out waiting for checkpoint save lock ${lockPath}, held by ` +
						`process ${process.pid}; if that process has stopped, delete ` +
						"the lock file",
				);
				return true;
			},
		);
	});
});

test("chunk writers wait for a cleanup lock held on another host", async () => {
	await withTempDirectory(async (directory) => {
		const gcLockPath = join(directory, ".gc-lock");
		await writeFile(gcLockPath, JSON.stringify({ pid: 7, host: otherHost }));
		await assert.rejects(
			afterLockWaitExpires(() => acquireCheckpointChunkWriter(directory)),
			(error) => {
				assert.equal(
					error.message,
					`Timed out waiting for checkpoint chunk cleanup lock ${gcLockPath}, ` +
						`held by process 7 on host ${otherHost}; if that process has ` +
						"stopped, delete the lock file",
				);
				return true;
			},
		);
		// Cleanup skips chunks while another host's writer marker remains.
		await rm(gcLockPath);
		await writeFile(
			join(directory, ".writer-7-remote.lock"),
			JSON.stringify({ pid: 7, host: otherHost }),
		);
		assert.equal(await tryAcquireChunkCleanupLock(directory), undefined);
	});
});

test("cleanup releases its lock when listing the directory fails", async () => {
	await withTempDirectory(async (directory) => {
		const original = fs.readdir;
		fs.readdir = async () => {
			throw new Error("directory unavailable");
		};
		syncBuiltinESMExports();
		try {
			await assert.rejects(
				tryAcquireChunkCleanupLock(directory),
				/directory unavailable/u,
			);
			await assert.rejects(readFile(join(directory, ".gc-lock")), {
				code: "ENOENT",
			});
		} finally {
			fs.readdir = original;
			syncBuiltinESMExports();
		}
	});
});

test("a writer releases its marker if the cleanup lock check fails", async () => {
	await withTempDirectory(async (directory) => {
		const original = fs.readFile;
		let checks = 0;
		fs.readFile = async (path, ...args) => {
			if (path === join(directory, ".gc-lock") && ++checks === 3)
				throw new Error("cleanup lock unavailable");
			return original(path, ...args);
		};
		syncBuiltinESMExports();
		try {
			await assert.rejects(
				acquireCheckpointChunkWriter(directory),
				/cleanup lock unavailable/u,
			);
		} finally {
			fs.readFile = original;
			syncBuiltinESMExports();
		}
		assert.deepEqual(await fs.readdir(directory), []);
	});
});

test("a save reports a timeout when the holder releases its lock during inspection", async () => {
	await withTempDirectory(async (directory) => {
		const path = join(directory, "save-lock");
		await writeFile(path, ownerFileContents());
		const original = fs.readFile;
		let checks = 0;
		fs.readFile = async (file, ...args) => {
			if (file === path && ++checks === 2) await rm(path);
			return original(file, ...args);
		};
		syncBuiltinESMExports();
		try {
			await assert.rejects(
				afterLockWaitExpires(() => acquireCheckpointSaveLock(path)),
				(error) =>
					error.message ===
					`Timed out waiting for checkpoint save lock ${path}`,
			);
		} finally {
			fs.readFile = original;
			syncBuiltinESMExports();
		}
	});
});
