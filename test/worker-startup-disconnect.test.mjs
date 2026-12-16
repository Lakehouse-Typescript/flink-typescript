import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import test from "node:test";
import { fileURLToPath } from "node:url";

test("a worker does not start a job when IPC closes during module loading", async () => {
	const preload = `
		import { once } from "node:events";
		const disconnected = once(process, "disconnect");
		process.send("preload-ready");
		await disconnected;
		await new Promise((resolve) => setTimeout(resolve, 50));
	`;
	const child = fork(
		fileURLToPath(new URL("../dist/stream/worker-entry.js", import.meta.url)),
		[
			fileURLToPath(new URL("./worker-fixture-hung-job.mjs", import.meta.url)),
			"startup-disconnect",
		],
		{
			execArgv: [
				"--import",
				`data:text/javascript,${encodeURIComponent(preload)}`,
			],
			stdio: ["ignore", "ignore", "inherit", "ipc"],
		},
	);
	const exit = once(child, "exit");
	const timeout = setTimeout(() => child.kill("SIGKILL"), 5_000);
	try {
		assert.equal((await once(child, "message"))[0], "preload-ready");
		child.disconnect();
		assert.deepEqual(await exit, [1, null]);
	} finally {
		clearTimeout(timeout);
		if (child.exitCode === null && child.signalCode === null)
			child.kill("SIGKILL");
	}
});
