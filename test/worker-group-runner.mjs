import { submitWorkerGroup } from "../dist/stream/worker-process.js";

/**
 * Run a job module in a local worker group whose processes see `env` as
 * environment variables. A group that has not settled within `timeoutMs`
 * is cancelled, so a hung job fails the test that runs it instead of
 * blocking it.
 */
export async function runWorkerGroup(
	moduleUrl,
	workers,
	jobName,
	{ env = {}, timeoutMs = 15_000 } = {},
) {
	const previous = new Map(
		Object.keys(env).map((name) => [name, process.env[name]]),
	);
	let group;
	try {
		Object.assign(process.env, env);
		// Worker processes start, and copy the environment, before this returns.
		group = submitWorkerGroup(moduleUrl, workers, jobName, {
			cancelTimeoutMs: 1_000,
			killTimeoutMs: 500,
		});
	} finally {
		for (const [name, value] of previous) {
			if (value === undefined) delete process.env[name];
			else process.env[name] = value;
		}
	}
	const timer = setTimeout(
		() =>
			group.cancel(
				new Error(`Worker group ${jobName} did not finish in ${timeoutMs} ms`),
			),
		timeoutMs,
	);
	try {
		return await group.completion;
	} finally {
		clearTimeout(timer);
	}
}

/** Worker slot lists, `count` workers with one slot each. */
export function singleSlotWorkers(count) {
	return Array.from({ length: count }, (_, index) => ({
		id: `worker-${String.fromCharCode(97 + index)}`,
		slots: 1,
	}));
}

/**
 * What every sink writer of the group returned. A worker reports the value
 * of its only writer of a sink, or an array when it runs several, and no
 * entry for a sink it does not run.
 */
export function writerResults({ workers }) {
	return workers.flatMap(({ result }) =>
		result.sinks.flatMap(({ value }) => value),
	);
}
