import { submitWorkerGroup } from "../dist/stream/worker-process.js";

/**
 * Starts a hung worker group and prints the worker process IDs. With the
 * argument "exit" the parent then exits normally; otherwise it waits to be
 * killed.
 */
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
	if (process.argv[2] === "exit") process.exit(0);
}, 300);
