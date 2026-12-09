// Writes keyed-state-p2.savepoint, the savepoint compatibility fixture.
//
// The fixture guards compatibility: test/savepoint-compatibility.test.mjs
// restores this file, written by an earlier build, and checks the state it
// carries. Regenerating it with the current build makes that test compare the
// build with itself, so do not regenerate it casually, for example to make a
// failing test pass. A failure means savepoints written by earlier releases no
// longer restore. Fix the restore path, or add a migration and keep the old
// fixture alongside a new one.
//
// The fixture was written from commit 361c51b with:
//
//   npm run build
//   node test/fixtures/savepoints/generate-keyed-state-savepoint.mjs --force
//
// Without --force the script refuses to replace an existing fixture. With an
// output path argument it writes there instead, which is how to inspect what
// the current build would write.

import { existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
	buildJob,
	fixtureParallelism,
	jobName,
	sinkValues,
} from "./keyed-state-job.mjs";

const fixturePath = join(
	dirname(fileURLToPath(import.meta.url)),
	"keyed-state-p2.savepoint",
);
const args = process.argv.slice(2);
const force = args.includes("--force");
const outputPath = args.find((arg) => arg !== "--force") ?? fixturePath;

if (outputPath === fixturePath && existsSync(fixturePath) && !force) {
	console.error(
		`${fixturePath} exists. It guards savepoint compatibility; pass --force only if you mean to replace it.`,
	);
	process.exit(1);
}

const environment = buildJob(fixtureParallelism);
const result = await environment.execute(jobName);
await environment.createSavepoint(outputPath, jobName);
for (const [sink, values] of Object.entries(sinkValues(result))) {
	console.log(`${sink}: ${values.length} records`);
}
console.log(`Wrote ${outputPath}`);
