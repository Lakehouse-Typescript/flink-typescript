import { StreamExecutionEnvironment } from "../dist/index.js";

const actual = [];
const env = new StreamExecutionEnvironment();
env
	.fromElements(1, 2, 3)
	.mapSync((value) => value * 2)
	.forEach((value) => {
		actual.push(value);
	});

await env.execute("runtime-smoke");

if (actual.join(",") !== "2,4,6") {
	throw new Error(`Runtime smoke produced ${actual.join(",")}`);
}

console.log("Runtime smoke passed");
