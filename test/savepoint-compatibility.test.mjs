import assert from "node:assert/strict";
import { copyFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import * as cepJob from "./fixtures/savepoints/cep-job.mjs";
import {
	buildJob,
	jobName,
	sinkValues,
} from "./fixtures/savepoints/keyed-state-job.mjs";

// Restores test/fixtures/savepoints/keyed-state-p2.savepoint, written by an
// earlier build at parallelism 2, and checks the state it carries by feeding
// the job more records. The expected values are hard-coded from the saved
// records, not computed by the build. If this fails, savepoints from earlier
// releases no longer restore; see the generator script before touching the
// fixture.

const fixture = fileURLToPath(
	new URL("./fixtures/savepoints/keyed-state-p2.savepoint", import.meta.url),
);

const laterEvents = [
	{ id: "e9", user: "alice", kind: "buy", amount: 2 },
	{ id: "e10", user: "bob", kind: "view", amount: 1 },
	{ id: "e11", user: "carol", kind: "buy", amount: 6 },
	{ id: "e12", user: "frank", kind: "view", amount: 9 },
	{ id: "e13", user: "dave", kind: "view", amount: 1 },
	{ id: "e14", user: "erin", kind: "buy", amount: 2 },
];

// Each profile continues from the key's saved visit count, amount by kind and
// amount history; frank is a new key.
const expectedProfiles = [
	{
		user: "alice",
		visits: 4,
		byKind: { buy: 9, view: 7 },
		amounts: [3, 7, 4, 2],
	},
	{ user: "bob", visits: 3, byKind: { buy: 10, view: 3 }, amounts: [10, 2, 1] },
	{ user: "carol", visits: 2, byKind: { buy: 6, view: 1 }, amounts: [1, 6] },
	{ user: "dave", visits: 2, byKind: { buy: 5, view: 1 }, amounts: [5, 1] },
	{ user: "erin", visits: 2, byKind: { buy: 10 }, amounts: [8, 2] },
	{ user: "frank", visits: 1, byKind: { view: 9 }, amounts: [9] },
];

// The reduce continues from each key's saved running total.
const expectedTotals = [
	{ id: "e9", user: "alice", kind: "buy", amount: 16 },
	{ id: "e10", user: "bob", kind: "view", amount: 13 },
	{ id: "e11", user: "carol", kind: "buy", amount: 7 },
	{ id: "e13", user: "dave", kind: "view", amount: 6 },
	{ id: "e14", user: "erin", kind: "buy", amount: 10 },
	{ id: "e12", user: "frank", kind: "view", amount: 9 },
];

const savedIds = ["e1", "e2", "e3", "e4", "e5", "e6", "e7", "e8"];

function byUser(a, b) {
	return a.user.localeCompare(b.user);
}

async function restoreFixture(parallelism) {
	// Restore from a copy so that no run can change the committed fixture.
	const directory = await mkdtemp(join(tmpdir(), "savepoint-compat-"));
	try {
		const path = join(directory, "keyed-state-p2.savepoint");
		await copyFile(fixture, path);
		const environment = buildJob(parallelism, laterEvents);
		environment.restoreFromSavepoint(path);
		return sinkValues(await environment.execute(jobName));
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

function assertRestoredState(values, parallelism) {
	assert.deepEqual(values.profiles.toSorted(byUser), expectedProfiles);
	assert.deepEqual(values.totals.toSorted(byUser), expectedTotals);
	assert.deepEqual(
		values.seen.map(({ id }) => id).toSorted(),
		laterEvents.map(({ id }) => id).toSorted(),
	);
	// The first record on each subtask reports the operator list state the
	// subtask restored; together they hold every saved ID exactly once.
	const restored = values.seen
		.filter(({ restored }) => restored !== undefined)
		.map(({ restored }) => restored);
	assert.equal(restored.length, parallelism);
	assert.deepEqual(restored.flat().toSorted(), savedIds);
	return restored;
}

test("a parallelism-2 savepoint from an earlier build restores at parallelism 2", async () => {
	const restored = assertRestoredState(await restoreFixture(2), 2);
	// Without rescaling, each subtask gets back the list it saved.
	assert.deepEqual(restored.map((ids) => ids.toSorted()).toSorted(), [
		["e1", "e3", "e5", "e7"],
		["e2", "e4", "e6", "e8"],
	]);
});

test("a parallelism-2 savepoint from an earlier build restores rescaled to 3", async () => {
	assertRestoredState(await restoreFixture(3), 3);
});

test("a parallelism-2 savepoint from an earlier build restores rescaled to 1", async () => {
	assertRestoredState(await restoreFixture(1), 1);
});

// Restores test/fixtures/savepoints/cep-p1.savepoint, written by an earlier
// build whose CEP operator kept each key's partial matches and the records
// waiting for the watermark in one value state. The restored job must
// continue those matches, match the waiting records in event-time order
// with the records it reads next, and expire matches on time. The expected
// matches are hard-coded; see cep-job.mjs for the records.
test("a CEP savepoint from an earlier build restores partial matches and waiting records", async () => {
	const directory = await mkdtemp(join(tmpdir(), "savepoint-compat-"));
	try {
		const path = join(directory, "cep-p1.savepoint");
		await copyFile(
			fileURLToPath(
				new URL("./fixtures/savepoints/cep-p1.savepoint", import.meta.url),
			),
			path,
		);
		const { environment } = cepJob.buildJob(cepJob.laterEvents);
		environment.restoreFromSavepoint(path);
		const values = cepJob.sinkValues(await environment.execute(cepJob.jobName));
		// Keyed subtasks can emit in different orders. Preserve order within each key.
		const byKey = (matches) => {
			const groups = {};
			for (const match of matches) {
				const key = match[0].split("-")[0];
				groups[key] ??= [];
				groups[key].push(match);
			}
			return groups;
		};
		// y-start-1's match expired at 140, before y-end-1.
		assert.deepEqual(byKey(values.bounded), {
			x: [
				["x-start-1", "x-middle-1", "x-end-1"],
				["x-start-2", "x-middle-2", "x-end-1"],
			],
			y: [["y-start-2", "y-middle-2", "y-end-1"]],
			z: [["z-start", "z-middle", "z-end"]],
		});
		// z matched before the savepoint.
		assert.deepEqual(byKey(values.unbounded), {
			x: [
				["x-start-1", "x-end-1"],
				["x-start-2", "x-end-1"],
			],
			y: [
				["y-start-1", "y-end-1"],
				["y-start-2", "y-end-1"],
			],
		});
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
});
