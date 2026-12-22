import childProcess from "node:child_process";
import { syncBuiltinESMExports } from "node:module";
import { submitJobModule } from "../dist/stream/worker-process.js";

let child;
const fork = childProcess.fork;
childProcess.fork = (...args) => (child = fork(...args));
syncBuiltinESMExports();
const job = submitJobModule(
	new URL("./worker-fixture-busy-job.mjs", import.meta.url),
	"busy",
	{
		cancelTimeoutMs: 250,
		killTimeoutMs: 250,
	},
);
void job.completion.catch(() => {});
console.log(child.pid);
