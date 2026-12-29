import { execFileSync } from "node:child_process";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
	collectSink,
	MapStateDescriptor,
	OutputTag,
	StreamExecutionEnvironment,
	TableEnvironment,
	ValueStateDescriptor,
	WatermarkStrategy,
} from "../dist/index.js";
import { asyncWaitTransform } from "../dist/stream/async-io.js";
import { elasticsearchSink } from "../dist/stream/elasticsearch-sink.js";
import { assertCurrentKeyTokens } from "../dist/stream/key-token-compatibility.js";
import { keyedValueToken } from "../dist/stream/managed-state.js";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

async function sqlRow(query) {
	const env = new StreamExecutionEnvironment();
	const sink = TableEnvironment.create(env)
		.sqlQuery(query)
		.toChangelogStream()
		.sinkTo(collectSink());
	const changes = sink.valueFrom(await env.execute()).map(({ value }) => value);
	return changes.at(-1).row;
}

test("a second timestamp assigner replaces upstream watermarks instead of making records late", async () => {
	// Each event's `b` is 500 ms behind its `a`. The first generator emits a
	// watermark at every `a`, which runs ahead of every `b`.
	const perEvent = WatermarkStrategy.forGenerator(() => ({
		onEvent(_event, timestamp, output) {
			output.emitWatermark(timestamp);
		},
		onPeriodicEmit() {},
	}));
	const env = new StreamExecutionEnvironment();
	const late = new OutputTag("late");
	const events = Array.from({ length: 10 }, (_, index) => ({
		a: 1_000 + index * 10,
		b: 500 + index * 10,
	}));
	const windows = env
		.fromElements(...events)
		.assignTimestampsAndWatermarks((event) => event.a, perEvent, "By A")
		.map((event) => event)
		.assignTimestampsAndWatermarks(
			(event) => event.b,
			WatermarkStrategy.forMonotonousTimestamps(),
			"By B",
		)
		.keyBy(() => "k")
		.windowTumbling(1_000)
		.sideOutputLateData(late)
		.process({
			process(_key, context, values, out) {
				const { start, end } = context.window();
				out.collect(`[${start},${end}) n=${[...values].length}`);
			},
		});
	const main = windows.sinkTo(collectSink());
	const lateRecords = windows.getSideOutput(late).sinkTo(collectSink());
	const result = await env.execute("reassigned event time");
	assert.deepEqual(
		main.valueFrom(result).map(({ value }) => value),
		["[0,1000) n=10"],
	);
	assert.deepEqual(lateRecords.valueFrom(result), []);
});

test("keys between -1 and 0 restore after a failure, unlike legacy negative zero", async () => {
	for (const key of [-0.5, [-0.25]]) {
		let failed = false;
		const env = new StreamExecutionEnvironment()
			.enableCheckpointing(5)
			.setRestartStrategy({ maxAttempts: 2, delayMs: 0 });
		const sink = env
			.fromCollection(Array.from({ length: 200 }, (_, index) => index))
			.map(async (index) => {
				if (index === 150 && !failed) {
					failed = true;
					throw new Error("fail once");
				}
				// Leave time for checkpoints before the failure.
				if (index % 20 === 0) await sleep(1);
				return { key };
			})
			.keyBy((record) => record.key)
			.process(() => {
				let count;
				return {
					open(context) {
						count = context.getState(new ValueStateDescriptor("count", 0));
					},
					processElement(_record, _context, out) {
						count.update(count.value() + 1);
						out.collect(count.value());
					},
				};
			})
			.sinkTo(collectSink());
		const counts = sink.valueFrom(await env.execute("fractional keys"));
		assert.equal(failed, true);
		assert.equal(counts.at(-1).value, 200, JSON.stringify(key));
	}
	assert.doesNotThrow(() =>
		assertCurrentKeyTokens(
			new Map([[keyedValueToken(-0.5), { key: -0.5, value: 1 }]]),
		),
	);
	assert.throws(
		() =>
			assertCurrentKeyTokens(new Map([["number:-0", { key: -0, value: 1 }]])),
		/legacy negative-zero keys/u,
	);
});

test("a savepoint of a finished bounded job does not restore its final watermark", async () => {
	await checkFinishedSavepoint(WatermarkStrategy.forBoundedOutOfOrderness(0));
});

test("a finished job's last per-event watermark leaves earlier new input on time", async () => {
	await checkFinishedSavepoint(
		WatermarkStrategy.forGenerator(() => ({
			onEvent(_record, timestamp, output) {
				output.emitWatermark(timestamp - 1);
			},
			onPeriodicEmit() {},
		})),
	);
});

async function checkFinishedSavepoint(strategy) {
	const directory = await mkdtemp(join(tmpdir(), "flink-final-watermark-"));
	try {
		const late = new OutputTag("late");
		const build = (records) => {
			const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
			const timed = env
				.fromCollection(records)
				.uid("source")
				.assignTimestampsAndWatermarks((record) => record.ts, strategy)
				.uid("watermarks");
			const windows = timed
				.keyBy((record) => record.k)
				.windowTumbling(1_000)
				.sideOutputLateData(late)
				.reduce((total, record) => ({ ...record, n: total.n + record.n }))
				.uid("windows");
			const watermarks = timed
				.keyBy((record) => record.k)
				.process({
					processElement(record, context, out) {
						out.collect(context.timerService().currentWatermark() < record.ts);
					},
				})
				.uid("process");
			return {
				env,
				windows: windows.sinkTo(collectSink(), "windows"),
				late: windows.getSideOutput(late).sinkTo(collectSink(), "late"),
				onTime: watermarks.sinkTo(collectSink(), "on-time"),
			};
		};
		const first = [
			{ k: "a", ts: 3_100, n: 1 },
			{ k: "a", ts: 3_200, n: 1 },
		];
		const original = build(first);
		await original.env.execute("job");
		const path = await original.env.createSavepoint(
			join(directory, "savepoint"),
			"job",
		);
		const restored = build([
			...first,
			{ k: "a", ts: 100, n: 1 },
			{ k: "a", ts: 200, n: 1 },
			{ k: "a", ts: 5_100, n: 1 },
			{ k: "a", ts: 5_200, n: 1 },
		]);
		const result = await restored.env.restoreFromSavepoint(path).execute("job");
		assert.deepEqual(
			restored.windows.valueFrom(result).map(({ value }) => value),
			[
				{ k: "a", ts: 200, n: 2 },
				{ k: "a", ts: 5_200, n: 2 },
			],
		);
		assert.deepEqual(restored.late.valueFrom(result), []);
		assert.deepEqual(
			restored.onTime.valueFrom(result).map(({ value }) => value),
			[true, true, true, true],
		);
	} finally {
		await rm(directory, { recursive: true, force: true });
	}
}

test("heap MapState iterates the entries present when the loop began", async () => {
	const env = new StreamExecutionEnvironment();
	const sink = env
		.fromElements("user")
		.keyBy((key) => key)
		.process({
			open(context) {
				this.map = context.getMapState(new MapStateDescriptor("items"));
			},
			processElement(_key, _context, out) {
				const { map } = this;
				map.put(1, "a");
				map.put(2, "b");
				map.put(3, "c");
				let visited = 0;
				// Moving every entry to a new key must not revisit the moved ones.
				for (const [key, value] of map.entries()) {
					visited += 1;
					if (visited > 10) break;
					map.remove(key);
					map.put(key + 10, value);
				}
				out.collect({ visited, keys: [...map.keys()] });
			},
		})
		.sinkTo(collectSink());
	assert.deepEqual(sink.valueFrom(await env.execute())[0].value, {
		visited: 3,
		keys: [11, 12, 13],
	});
});

test("a cancelled job waits for a shared source to finish closing", async () => {
	const log = [];
	const env = new StreamExecutionEnvironment();
	const source = env.fromAsyncIterable(async function* () {
		try {
			for (let index = 0; ; index += 1) {
				await sleep(1);
				yield index;
			}
		} finally {
			await sleep(50);
			log.push("source closed");
		}
	});
	const drain = (name) => ({
		name,
		async write(records) {
			for await (const _record of records);
			return 0;
		},
	});
	source.sinkTo(drain("a"));
	source.sinkTo(drain("b"));
	await assert.rejects(
		env.execute("cancelled fan-out", { signal: AbortSignal.timeout(30) }),
	);
	log.push("execute settled");
	assert.deepEqual(log, ["source closed", "execute settled"]);
});

test("the Elasticsearch sink sends buffered documents when a checkpoint is prepared", async () => {
	const requests = [];
	const client = {
		async bulk(request) {
			requests.push(request.operations.filter((_, index) => index % 2 === 0));
			return {
				errors: false,
				items: Array.from({ length: request.operations.length / 2 }, () => ({
					index: { status: 201 },
				})),
			};
		},
	};
	const writer = elasticsearchSink({
		client,
		index: "orders",
		documentId: (record) => record.id,
		batchSize: 100,
	}).createWriter({ signal: new AbortController().signal });
	const atBarrier = deferred();
	const resume = deferred();
	const records = (async function* () {
		yield { value: { id: "a" }, timestamp: undefined };
		yield { value: { id: "b" }, timestamp: undefined };
		atBarrier.resolve();
		await resume.promise;
		yield { value: { id: "c" }, timestamp: undefined };
	})();
	const writing = writer.write(records, {
		signal: new AbortController().signal,
	});
	await atBarrier.promise;
	await writer.prepareCheckpoint();
	assert.deepEqual(
		requests.map((ids) => ids.map(({ index }) => index._id)),
		[["a", "b"]],
	);
	resume.resolve();
	assert.equal(await writing, 3);
	assert.deepEqual(
		requests.map((ids) => ids.map(({ index }) => index._id)),
		[["a", "b"], ["c"]],
	);
});

test("async wait stops retrying at the end of input even when every slot is busy", async () => {
	let attempts = 0;
	const transform = asyncWaitTransform(
		() => ({
			asyncInvoke(value, future) {
				attempts += 1;
				future.complete(attempts === 1 ? [] : [value]);
			},
		}),
		() => 1,
		"retry-at-capacity",
		{
			capacity: 1,
			timeoutMs: 60_000,
			retryStrategy: {
				canRetry: () => true,
				getBackoffTimeMillis: () => 30_000,
				getRetryPredicate: () => ({
					resultPredicate: (result) => result.length === 0,
				}),
			},
		},
	);
	const started = Date.now();
	const output = [];
	for await (const element of transform(
		(async function* () {
			yield { value: "x", timestamp: 1 };
		})(),
		{
			executionId: "retry-at-capacity",
			jobName: "retry-at-capacity",
			signal: new AbortController().signal,
			restoredState: new Map(),
		},
	))
		output.push(element);
	// The scheduled retry runs at once and no further retry starts.
	assert.deepEqual(output, [{ value: "x", timestamp: 1 }]);
	assert.equal(attempts, 2);
	assert.ok(Date.now() - started < 10_000);
});

test("async wait restores in-flight requests within its capacity", async () => {
	let inFlight = 0;
	let maximum = 0;
	const transform = asyncWaitTransform(
		() => ({
			asyncInvoke(value, future) {
				inFlight += 1;
				maximum = Math.max(maximum, inFlight);
				setTimeout(() => {
					inFlight -= 1;
					future.complete([value]);
				}, 2);
			},
		}),
		() => 7,
		"restored-capacity",
		{ capacity: 2, timeoutMs: 60_000 },
	);
	const pendingRecords = Array.from({ length: 6 }, (_, index) => ({
		value: index,
		timestamp: index,
	}));
	const output = [];
	for await (const element of transform(
		(async function* () {
			yield { value: 6, timestamp: 6 };
		})(),
		{
			executionId: "restored-capacity",
			jobName: "restored-capacity",
			signal: new AbortController().signal,
			restoredState: new Map([
				[
					"operator:7",
					{
						kind: "async-wait",
						version: 1,
						functionState: undefined,
						pendingRecords,
					},
				],
			]),
		},
	))
		output.push(element.value);
	assert.deepEqual(output, [0, 1, 2, 3, 4, 5, 6]);
	assert.equal(maximum, 2);
});

test("sink record counts leave out side outputs that pass the sink by", async () => {
	const odd = new OutputTag("odd");
	const env = new StreamExecutionEnvironment();
	const evens = env
		.fromElements(1, 2, 3, 4, 5, 6)
		.process({
			processElement(value, context, out) {
				if (value % 2) context.output(odd, value);
				else out.collect(value);
			},
		})
		.sinkTo(collectSink(), "Evens");
	const result = await env.execute("side-output metrics");
	const group = result.metrics.find(({ scope }) =>
		decodeURIComponent(scope).startsWith("sink-1-Evens"),
	);
	assert.equal(evens.valueFrom(result).length, 3);
	assert.equal(group.metrics.numRecordsIn.value, 3);
});

test("savepoint requests settle when a submitted job fails before it starts", async () => {
	const cases = [
		(env) =>
			env
				.fromElements(1)
				.sinkTo(collectSink(), { deliveryGuarantee: "exactly-once" }),
		(env, options) => {
			env.fromElements(1).sinkTo(collectSink());
			options.signal = AbortSignal.abort(new Error("cancelled before start"));
		},
	];
	for (const build of cases) {
		const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
		const options = {};
		build(env, options);
		const job = env.submit("never started", options);
		await assert.rejects(job.completion);
		const outcome = await Promise.race([
			job.triggerSavepoint("unused-savepoint").then(
				() => "resolved",
				() => "rejected",
			),
			sleep(5_000).then(() => "pending"),
		]);
		assert.equal(outcome, "rejected");
	}
});

test("SQL SUM adds integers exactly beyond the safe integer range", async () => {
	assert.deepEqual(
		await sqlRow(
			"SELECT SUM(x) AS total FROM (VALUES (9007199254740991), (2)) AS t(x)",
		),
		{ total: 9007199254740993n },
	);
	// Literals beyond the safe range are bigints and share a group with numbers.
	assert.deepEqual(
		await sqlRow(
			"SELECT SUM(x) AS total FROM (VALUES (9007199254740993), (1)) AS t(x)",
		),
		{ total: 9007199254740994n },
	);
	assert.deepEqual(
		await sqlRow("SELECT SUM(x) AS total FROM (VALUES (1), (2)) AS t(x)"),
		{ total: 3 },
	);
});

test("SQL SUM turns floating-point when a fraction follows a large integer sum", async () => {
	const total = async (...values) => {
		const env = new StreamExecutionEnvironment();
		const tables = TableEnvironment.create(env);
		tables.createTemporaryView(
			"t",
			env.fromCollection(values.map((x) => ({ x }))),
		);
		const sink = tables
			.sqlQuery("SELECT SUM(x) AS total FROM t")
			.toChangelogStream()
			.sinkTo(collectSink());
		return sink.valueFrom(await env.execute()).at(-1).value.row.total;
	};
	assert.equal(await total(9007199254740991, 9, 0.5), 9007199254741000);
	assert.equal(await total(0.5, 9007199254740991, 9), 9007199254741000);
	assert.equal(await total(1n, 0.5, 2n), 3.5);
});

test("SQL casts follow Flink's string and floating-point conversion rules", async () => {
	assert.deepEqual(
		await sqlRow(`SELECT
      TRY_CAST('1' AS BOOLEAN) AS one,
      TRY_CAST(' Yes ' AS BOOLEAN) AS yes,
      TRY_CAST('n' AS BOOLEAN) AS n,
      TRY_CAST('maybe' AS BOOLEAN) AS maybe,
      TRY_CAST('12.7' AS INT) AS truncated,
      TRY_CAST('-7.9' AS BIGINT) AS negative,
      TRY_CAST('.' AS INT) AS dot,
      CAST(3e9 AS INT) AS saturated,
      CAST(-1e19 AS BIGINT) AS lowest`),
		{
			one: true,
			yes: true,
			n: false,
			maybe: null,
			truncated: 12,
			negative: -7n,
			dot: null,
			saturated: 2147483647,
			lowest: -9223372036854775808n,
		},
	);
});

test("SQL regex dot and whitespace classes follow Java", async () => {
	assert.deepEqual(
		await sqlRow(`SELECT
      REGEXP_EXTRACT('key=val' || CHR(13) || CHR(10) || 'next', 'key=(.*)', 1) AS line,
      REGEXP_EXTRACT('a' || CHR(133) || 'b', '.+') AS nel,
      REGEXP_EXTRACT('a' || CHR(10) || 'b', '(?s)a.b') AS dotall,
      REGEXP_COUNT('a b' || CHR(160) || 'c', '\\s') AS spaces,
      REGEXP_REPLACE('a' || CHR(11) || 'b', '\\s', '_') AS vertical_tab`),
		{
			line: "val",
			nel: "a",
			dotall: "a\nb",
			spaces: 1,
			vertical_tab: "a_b",
		},
	);
});

test("SQL casts convert booleans to numbers and timestamps to SQL strings", async () => {
	const timestamp = "CAST('2024-01-31 10:11:12.345' AS TIMESTAMP(3))";
	const row = await sqlRow(`SELECT
      CAST(TRUE AS INT) AS yes,
      CAST(FALSE AS DOUBLE) AS no,
      CAST(${timestamp} AS STRING) AS text,
      CAST(CAST(${timestamp} AS STRING) AS TIMESTAMP(3)) AS again`);
	assert.deepEqual(row, {
		yes: 1,
		no: 0,
		text: "2024-01-31 10:11:12.345",
		again: new Date("2024-01-31T10:11:12.345Z"),
	});
});

test("DATE_FORMAT pairs its week number with the matching week year", () => {
	// Intl selects its default locale when the process starts.
	const entry = new URL("../dist/index.js", import.meta.url).href;
	const program = `
		import { collectSink, StreamExecutionEnvironment, TableEnvironment } from "${entry}";
		${sqlRow.toString()}
		const weeks = [];
		for (const date of ["2023-12-31", "2021-01-01"]) {
			const row = await sqlRow("SELECT DATE_FORMAT(CAST('" + date + "' AS TIMESTAMP(3)), 'YYYY-ww') AS week");
			weeks.push(row.week);
		}
		console.log(JSON.stringify(weeks));
	`;
	for (const [locale, expected] of [
		["en_GB", ["2023-52", "2020-53"]],
		["en_US", ["2024-01", "2021-01"]],
	]) {
		const output = execFileSync(
			process.execPath,
			["--input-type=module", "-e", program],
			{
				encoding: "utf8",
				env: { ...process.env, LANG: locale, LC_ALL: locale },
			},
		);
		assert.deepEqual(JSON.parse(output), expected, locale);
	}
});

test("SQL regex functions accept nested classes and reject class intersections", async () => {
	assert.deepEqual(
		await sqlRow("SELECT REGEXP_EXTRACT('abc', '[a[bc]]+') AS r"),
		{ r: "abc" },
	);
	await assert.rejects(
		async () => sqlRow("SELECT REGEXP('b', '^[a-z&&[^b]]$') AS r"),
		/Invalid regular expression/u,
	);
});

test("SQL regex functions keep working after thousands of distinct patterns", async () => {
	const env = new StreamExecutionEnvironment();
	const table = TableEnvironment.create(env);
	const rows = Array.from({ length: 10_000 }, (_, id) => ({
		id,
		s: `user-${id}@x`,
		p: `^user-(${id})@[a-z]+$`,
	}));
	table.createTemporaryView("T", env.fromCollection(rows), {
		columns: ["id", "s", "p"],
	});
	const sink = table
		.sqlQuery("SELECT id, REGEXP_EXTRACT(s, p, 1) AS x FROM T")
		.toChangelogStream()
		.sinkTo(collectSink());
	const output = sink.valueFrom(await env.execute());
	assert.equal(output.length, rows.length);
	assert.deepEqual(
		output.filter(({ value: { row } }) => row.x !== String(row.id)),
		[],
	);
});
