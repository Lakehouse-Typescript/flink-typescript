import { workerData } from "node:worker_threads";

const { parentProcessId, timeoutMs } = workerData as {
	readonly parentProcessId: number;
	readonly timeoutMs: number;
};

let parentLostAt: number | undefined;
setInterval(
	() => {
		if (parentLostAt === undefined) {
			let parentAlive = process.ppid === parentProcessId;
			if (parentAlive) {
				try {
					process.kill(parentProcessId, 0);
				} catch (error) {
					parentAlive = (error as NodeJS.ErrnoException).code === "EPERM";
				}
			}
			if (parentAlive) return;
			parentLostAt = Date.now();
		}
		if (Date.now() - parentLostAt >= timeoutMs)
			process.kill(process.pid, "SIGKILL");
	},
	Math.max(20, Math.min(1_000, Math.ceil(timeoutMs / 4))),
);
