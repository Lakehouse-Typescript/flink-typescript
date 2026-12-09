import { submitWorkerGroup } from "../dist/stream/worker-process.js";

/**
 * Starts a hung worker group and prints the worker process IDs. With the
 * argument "exit" the parent then exits normally; with "kill" it waits to be
 * killed. Without an argument, as when the test runner loads every file in
 * this folder, it does nothing.
 */
const mode = process.argv[2];
if (mode === "exit" || mode === "kill") {
	const group = submitWorkerGroup(
		new URL("./worker-fixture-hung-job.mjs", import.meta.url),
		[
			{ id: "hung-a", slots: 1 },
			{ id: "hung-b", slots: 1 },
		],
		"orphan-check",
		{ cancelTimeoutMs: 200, killTimeoutMs: 200 },
	);
	group.completion.catch(() => {});
	setTimeout(() => {
		console.log(JSON.stringify(group.children.map((child) => child.pid)));
		if (mode === "exit") process.exit(0);
	}, 300);
}
