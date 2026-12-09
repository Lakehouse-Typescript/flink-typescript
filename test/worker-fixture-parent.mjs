import childProcess from "node:child_process";
import { syncBuiltinESMExports } from "node:module";
import { submitWorkerGroup } from "../dist/stream/worker-process.js";

/**
 * Starts a hung worker group and prints the worker process IDs. With the
 * argument "exit" the parent then exits normally; with "kill" it waits to be
 * killed. Without an argument, as when the test runner loads every file in
 * this folder, it does nothing.
 */
const mode = process.argv[2];
if (mode === "exit" || mode === "kill") {
	const children = [];
	const originalFork = childProcess.fork;
	childProcess.fork = (...args) => {
		const child = originalFork(...args);
		children.push(child);
		return child;
	};
	syncBuiltinESMExports();
	const group = submitWorkerGroup(
		new URL("./worker-fixture-hung-job.mjs", import.meta.url),
		[
			{ id: "hung-a", slots: 1 },
			{ id: "hung-b", slots: 1 },
		],
		"orphan-check",
		{ cancelTimeoutMs: 200, killTimeoutMs: 200 },
	);
	childProcess.fork = originalFork;
	syncBuiltinESMExports();
	group.completion.catch(() => {});
	setTimeout(() => {
		console.log(JSON.stringify(children.map((child) => child.pid)));
		if (mode === "exit") process.exit(0);
	}, 300);
}
