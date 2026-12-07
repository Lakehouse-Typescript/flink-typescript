import assert from "node:assert/strict";
import test from "node:test";
import {
	MetricReporterRuntime,
	validateMetricReporterOptions,
} from "../dist/stream/metric-reporter-runtime.js";
import { MetricRegistry } from "../dist/stream/metrics.js";

function deferred() {
	let resolve;
	const promise = new Promise((done) => {
		resolve = done;
	});
	return { promise, resolve };
}

const pause = (milliseconds) =>
	new Promise((resolve) => setTimeout(resolve, milliseconds));

test("metric reporter validates intervals, reports snapshots, and closes after reports finish", async () => {
	validateMetricReporterOptions({});
	validateMetricReporterOptions({ intervalMs: 1, onError() {} });
	assert.throws(
		() => validateMetricReporterOptions(null),
		/options must be an object/u,
	);
	assert.throws(
		() => validateMetricReporterOptions({ intervalMs: 0 }),
		/intervalMs/u,
	);
	assert.throws(
		() => validateMetricReporterOptions({ intervalMs: 2_147_483_648 }),
		/intervalMs/u,
	);
	assert.throws(
		() => validateMetricReporterOptions({ onError: "invalid" }),
		/onError/u,
	);

	const registry = new MetricRegistry();
	registry.rootGroup.addGroup("job").counter("records").inc(3);
	const reportStarted = deferred();
	const releaseReport = deferred();
	const errors = [];
	const warnings = [];
	let reportCount = 0;
	const originalWarn = console.warn;
	console.warn = (...values) => warnings.push(values);
	try {
		const runtime = new MetricReporterRuntime(
			registry,
			[
				{
					factory() {
						throw new Error("factory failed");
					},
					options: {
						onError(_error, phase) {
							errors.push(phase);
						},
					},
				},
				{
					factory() {
						return { report: 3 };
					},
					options: {
						onError(_error, phase) {
							errors.push(phase);
						},
					},
				},
				{
					factory() {
						return {
							open() {
								throw new Error("open failed");
							},
							report() {},
							close() {
								throw new Error("open cleanup failed");
							},
						};
					},
					options: {
						onError(_error, phase) {
							errors.push(phase);
						},
					},
				},
				{
					factory() {
						return {
							async report(groups) {
								assert.equal(groups[0].metrics.records.value, 3);
								reportCount += 1;
								reportStarted.resolve();
								if (reportCount > 1) return;
								await releaseReport.promise;
								throw new Error("report failed");
							},
							close() {
								throw new Error("close failed");
							},
						};
					},
					options: {
						intervalMs: 2,
						onError(_error, phase) {
							errors.push(phase);
							if (phase === "report" || phase === "close")
								throw new Error("handler failed");
						},
					},
				},
			],
			{ jobName: "reporter-test", executionId: "reporter-test-1" },
		);

		await runtime.start();
		await Promise.race([
			reportStarted.promise,
			pause(1000).then(() => {
				throw new Error("report did not start");
			}),
		]);
		let finished = false;
		const closing = runtime.close().then(() => {
			finished = true;
		});
		await pause(5);
		assert.equal(finished, false);
		releaseReport.resolve();
		await closing;
		assert.deepEqual(errors, [
			"factory",
			"factory",
			"open",
			"close",
			"report",
			"close",
		]);
		assert.equal(warnings.length, 4);
	} finally {
		console.warn = originalWarn;
	}
});

test("metric reporters accept default intervals and tolerate missing lifecycle hooks", async () => {
	let calls = 0;
	const runtime = new MetricReporterRuntime(
		new MetricRegistry(),
		[
			{
				factory: () => ({
					report() {
						calls += 1;
					},
				}),
				options: {},
			},
		],
		{ jobName: "default-interval", executionId: "default-interval-1" },
	);
	await runtime.start();
	await runtime.close();
	assert.equal(calls, 0);

	const empty = new MetricReporterRuntime(new MetricRegistry(), [], {
		jobName: "empty",
		executionId: "empty-1",
	});
	await empty.start();
	await empty.close();
});
