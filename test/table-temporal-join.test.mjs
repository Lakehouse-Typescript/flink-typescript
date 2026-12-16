import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
	collectSink,
	StreamExecutionEnvironment,
	TableEnvironment,
	TableQueryError,
	WatermarkStrategy,
} from "../dist/index.js";

function watermarked(stream, time, watermark) {
	return stream.assignTimestampsAndWatermarks(
		time,
		WatermarkStrategy.forGenerator(() => ({
			onEvent(row, _timestamp, output) {
				const value = watermark(row);
				if (value !== undefined) output.emitWatermark(value);
			},
			onPeriodicEmit() {},
		})),
	);
}

test("SQL temporal joins retain versions, deletions and the last equal-time change", async () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const probes = [15, 20, 25, 30, 35, 40, 45, 50, 55, 65].map((t) => ({
		id: t,
		currency: "EUR",
		t,
		...(t === 65 && { wm: 100 }),
	}));
	const versions = [
		{ kind: "insert", row: { currency: "EUR", rate: 1, t: 10 } },
		{ kind: "insert", row: { currency: "EUR", rate: 3, t: 30 } },
		{ kind: "insert", row: { currency: "EUR", rate: 2, t: 20 } },
		{ kind: "delete", row: { currency: "EUR", rate: 3, t: 40 } },
		{ kind: "update-after", row: { currency: "EUR", rate: 5, t: 50 } },
		{ kind: "insert", row: { currency: "EUR", rate: 6, t: 50, wm: 100 } },
	];
	tables.createTemporaryView(
		"Orders",
		watermarked(
			env.fromCollection(probes),
			(r) => r.t,
			(r) => r.wm,
		),
		{
			columns: ["id", "currency", "t", "wm"],
			eventTimeColumn: "t",
		},
	);
	tables.createTemporaryView(
		"Rates",
		tables.fromChangelogStream(
			watermarked(
				env.fromCollection(versions),
				(c) => c.row.t,
				(c) => c.row.wm,
			),
		),
		{
			columns: ["currency", "rate", "t", "wm"],
			eventTimeColumn: "t",
			primaryKey: ["currency"],
		},
	);
	const sink = tables
		.sqlQuery(
			`
		WITH v(code, rate, version_time) AS (SELECT currency, rate, t FROM Rates WHERE currency = 'EUR')
		SELECT o.id, r.rate FROM Orders o
		LEFT JOIN v FOR SYSTEM_TIME AS OF o.t AS r ON o.currency = r.code
	`,
			{ join: { parallelism: 2, uid: "temporal" } },
		)
		.toDataStream()
		.sinkTo(collectSink());
	const rows = sink
		.valueFrom(await env.execute())
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id);
	assert.deepEqual(rows, [
		{ id: 15, rate: 1 },
		{ id: 20, rate: 2 },
		{ id: 25, rate: 2 },
		{ id: 30, rate: 3 },
		{ id: 35, rate: 3 },
		{ id: 40, rate: null },
		{ id: 45, rate: null },
		{ id: 50, rate: 6 },
		{ id: 55, rate: 6 },
		{ id: 65, rate: 6 },
	]);
});

for (const watermark of [100, Number.MAX_SAFE_INTEGER])
	test(`temporal joins buffer late probes after watermark ${watermark}`, async () => {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		let releaseRight;
		const rightAllowed = new Promise((resolve) => {
			releaseRight = resolve;
		});
		let leftAdvanced;
		const leftReady = new Promise((resolve) => {
			leftAdvanced = resolve;
		});
		let observed;
		const outputSeen = new Promise((resolve) => {
			observed = resolve;
		});
		let lateSent;
		const late = new Promise((resolve) => {
			lateSent = resolve;
		});
		let correctionSent;
		const correction = new Promise((resolve) => {
			correctionSent = resolve;
		});
		let releaseAdvance;
		const advanceAllowed = new Promise((resolve) => {
			releaseAdvance = resolve;
		});
		const timeout = () =>
			sleep(5000, undefined, { ref: false }).then(() => {
				throw new Error("Temporal join stalled");
			});
		const left = env.fromAsyncIterable(
			(async function* () {
				yield { id: 1, k: "a", t: 15, wm: 0 };
				yield { id: 2, k: "a", t: 80, wm: watermark };
				leftAdvanced();
				await Promise.race([outputSeen, timeout()]);
				yield { id: 3, k: "a", t: 12 };
				lateSent();
				await Promise.race([advanceAllowed, timeout()]);
				yield {
					id: 4,
					k: "a",
					t: 110,
					wm: watermark === 100 ? 101 : undefined,
				};
			})(),
		);
		const right = env.fromAsyncIterable(
			(async function* () {
				yield { k: "a", t: 10, value: "old", wm: 0 };
				await Promise.race([rightAllowed, timeout()]);
				yield { k: "a", t: 12, value: "new", wm: watermark };
				await Promise.race([outputSeen, timeout()]);
				await Promise.race([late, timeout()]);
				await sleep(25);
				yield { k: "a", t: 12, value: "corrected" };
				correctionSent();
				await Promise.race([advanceAllowed, timeout()]);
				yield {
					k: "a",
					t: 120,
					value: "future",
					wm: watermark === 100 ? 101 : undefined,
				};
			})(),
		);
		const l = tables.fromDataStream(
			watermarked(
				left,
				(r) => r.t,
				(r) => r.wm,
			),
		);
		const r = tables.fromDataStream(
			watermarked(
				right,
				(r) => r.t,
				(r) => r.wm,
			),
		);
		const rows = [];
		l.leftTemporalJoin(r, {
			leftKey: (row) => row.k,
			rightKey: (row) => row.k,
			leftTime: (row) => row.t,
			rightTime: (row) => row.t,
			select: (a, b) => ({ id: a.id, value: b?.value ?? null }),
		})
			.toDataStream()
			.forEach((row) => {
				rows.push(row);
				observed();
			});
		const execution = env.execute();
		let initialRows;
		let lateWasEmitted;
		try {
			await Promise.race([leftReady, timeout()]);
			initialRows = [...rows];
			releaseRight();
			await Promise.race([correction, timeout()]);
			lateWasEmitted = rows.some((row) => row.id === 3);
		} finally {
			releaseRight();
			releaseAdvance();
			await execution;
		}
		assert.deepEqual(initialRows, []);
		assert.equal(lateWasEmitted, false);
		assert.deepEqual(
			rows.sort((a, b) => a.id - b.id),
			[
				{ id: 1, value: "new" },
				{ id: 2, value: "new" },
				{ id: 3, value: "corrected" },
				{ id: 4, value: "corrected" },
			],
		);
	});

test("SQL temporal joins require declared time and a complete primary key", () => {
	const env = new StreamExecutionEnvironment();
	const tables = TableEnvironment.create(env);
	const source = () => env.fromElements({ k: "a", t: 1 });
	tables.createTemporaryView("L", source(), {
		columns: ["k", "t"],
		eventTimeColumn: "t",
	});
	tables.createTemporaryView("R", source(), {
		columns: ["k", "t"],
		eventTimeColumn: "t",
		primaryKey: ["k"],
	});
	for (const sql of [
		"SELECT l.k FROM L l JOIN R FOR SYSTEM_TIME AS OF l.k r ON l.k = r.k",
		"SELECT l.k FROM L l JOIN R FOR SYSTEM_TIME AS OF l.t r ON l.t = r.t",
		"SELECT l.k FROM L l RIGHT JOIN R FOR SYSTEM_TIME AS OF l.t r ON l.k = r.k",
	])
		assert.throws(() => tables.sqlQuery(sql), TableQueryError, sql);
});

test("temporal joins restore buffered probes and versions after rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return structuredClone(snapshots.get(path));
		},
	};
	const ready = new Map();
	const started = ["left", "right"].map(
		(side) => new Promise((resolve) => ready.set(side, resolve)),
	);
	const source = (side, initial, remaining) => {
		let restored = false;
		return {
			checkpointMode: "request",
			restoreState(state) {
				restored = state?.started === true;
			},
			snapshotState() {
				return { started: true };
			},
			openWithCheckpoints(context) {
				if (restored) return [{ kind: "record", value: remaining }];
				return (async function* () {
					yield { kind: "record", value: initial };
					ready.get(side)();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	};
	const build = (parallelism) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		const stream = (side, initial, remaining) =>
			watermarked(
				env.fromSource(source(side, initial, remaining)).uid(side),
				(row) => row.t,
				(row) => row.wm,
			);
		const left = tables.fromDataStream(
			stream(
				"left",
				{ id: 1, k: "a", t: 15, wm: 0 },
				{ id: 2, k: "a", t: 25, wm: 100 },
			),
		);
		const right = tables.fromDataStream(
			stream(
				"right",
				{ k: "a", t: 10, value: "old", wm: 0 },
				{ k: "a", t: 20, value: "new", wm: 100 },
			),
		);
		const sink = left
			.leftTemporalJoin(right, {
				leftKey: (row) => row.k,
				rightKey: (row) => row.k,
				leftTime: (row) => row.t,
				rightTime: (row) => row.t,
				select: (a, b) => ({ id: a.id, value: b?.value ?? null }),
				uid: "temporal",
				parallelism,
			})
			.toDataStream()
			.sinkTo(collectSink());
		return { env, sink };
	};
	const first = build(2);
	const running = first.env.submit("temporal savepoint");
	try {
		await Promise.all(started);
		await running.triggerSavepoint("memory://temporal");
	} finally {
		running.cancel(new Error("saved"));
		await assert.rejects(running.completion, /saved/u);
	}
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://temporal");
	const rows = restored.sink
		.valueFrom(await restored.env.execute())
		.map(({ value }) => value)
		.sort((a, b) => a.id - b.id);
	assert.deepEqual(rows, [
		{ id: 1, value: "old" },
		{ id: 2, value: "new" },
	]);
});

test("terminal watermark timers survive savepoint rescaling", async () => {
	const snapshots = new Map();
	const storage = {
		async save(path, snapshot) {
			snapshots.set(path, snapshot);
		},
		async load(path) {
			return structuredClone(snapshots.get(path));
		},
	};
	let firstOutput;
	const output = new Promise((resolve) => {
		firstOutput = resolve;
	});
	const ready = new Map();
	const started = ["left", "right"].map(
		(side) => new Promise((resolve) => ready.set(side, resolve)),
	);
	const source = (side) => {
		let restored = false;
		return {
			checkpointMode: "request",
			restoreState(state) {
				restored = state?.started === true;
			},
			snapshotState() {
				return { started: true };
			},
			openWithCheckpoints(context) {
				if (restored)
					return side === "left"
						? []
						: [{ kind: "record", value: { k: "a", t: 2, value: "new" } }];
				return (async function* () {
					const value =
						side === "left"
							? { id: 1, k: "a", t: 1, wm: Number.MAX_SAFE_INTEGER }
							: { k: "a", t: 1, value: "old", wm: Number.MAX_SAFE_INTEGER };
					yield { kind: "record", value };
					if (side === "left") {
						await output;
						yield { kind: "record", value: { id: 2, k: "a", t: 2 } };
					}
					ready.get(side)();
					await new Promise((resolve) =>
						context.signal.addEventListener("abort", resolve, { once: true }),
					);
					context.signal.throwIfAborted();
				})();
			},
		};
	};
	const build = (parallelism) => {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1000);
		env.setSavepointStorage(storage);
		const tables = TableEnvironment.create(env);
		const input = (side) =>
			tables.fromDataStream(
				watermarked(
					env.fromSource(source(side)).uid(side),
					(row) => row.t,
					(row) => row.wm,
				),
			);
		const sink = input("left")
			.leftTemporalJoin(input("right"), {
				leftKey: (row) => row.k,
				rightKey: (row) => row.k,
				leftTime: (row) => row.t,
				rightTime: (row) => row.t,
				select: (a, b) => ({ id: a.id, value: b?.value ?? null }),
				uid: "temporal",
				parallelism,
			})
			.toDataStream()
			.mapSync((row) => {
				if (row.id === 1) firstOutput();
				return row;
			})
			.sinkTo(collectSink());
		return { env, sink };
	};
	const first = build(2);
	const running = first.env.submit("terminal timer savepoint");
	try {
		await Promise.all(started);
		await running.triggerSavepoint("memory://terminal-timer");
		const operator = snapshots
			.get("memory://terminal-timer")
			.operators.find(({ uid }) => uid === "temporal");
		assert.ok(
			[...operator.states.values()].some((state) =>
				[...state.timers.values()].some((bucket) =>
					bucket.timestamps.has(Number.POSITIVE_INFINITY),
				),
			),
		);
	} finally {
		running.cancel(new Error("saved"));
		await assert.rejects(running.completion, /saved/u);
	}
	const restored = build(3);
	restored.env.restoreFromSavepoint("memory://terminal-timer");
	assert.deepEqual(
		restored.sink
			.valueFrom(await restored.env.execute())
			.map(({ value }) => value),
		[{ id: 2, value: "new" }],
	);
});
