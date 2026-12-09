// Writes cep-p1.savepoint, the CEP savepoint compatibility fixture.
//
// The fixture guards compatibility: test/savepoint-compatibility.test.mjs
// restores this file, written by an earlier build, and checks the matches
// its CEP state leads to. Regenerating it with the current build makes that
// test compare the build with itself, so do not regenerate it casually. A
// failure means CEP savepoints written by earlier releases no longer
// restore; fix the restore path instead.
//
// The fixture was written from commit c7c52b6, whose CEP operator kept
// partial matches and buffered records in one value state, with:
//
//   npm run build
//   node test/fixtures/savepoints/generate-cep-savepoint.mjs --force
//
// Without --force the script refuses to replace an existing fixture. With an
// output path argument it writes there instead.

import { existsSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { buildJob, jobName, savedEvents } from "./cep-job.mjs";

const fixturePath = join(
	dirname(fileURLToPath(import.meta.url)),
	"cep-p1.savepoint",
);
const args = process.argv.slice(2);
const force = args.includes("--force");
const outputPath = resolve(
	args.find((arg) => arg !== "--force") ?? fixturePath,
);

if (outputPath === fixturePath && existsSync(fixturePath) && !force) {
	console.error(
		`${fixturePath} exists. It guards savepoint compatibility; pass --force only if you mean to replace it.`,
	);
	process.exit(1);
}

const { environment, opened } = buildJob(savedEvents, { holdOpen: true });
const running = environment.submit(jobName);
await opened;
await running.triggerSavepoint(outputPath);
running.cancel(new Error("Savepoint written"));
await running.completion.catch(() => {});
console.log(`Wrote ${outputPath}`);
