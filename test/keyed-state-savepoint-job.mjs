/**
 * The job behind test/fixtures/keyed-state-token-savepoint.bin. Keyed state
 * is stored under key tokens, so this job keeps value, list, and map state
 * for keys of every token form. The fixture was written by the build at
 * commit 361c51b; restoring it checks that key tokens have not changed.
 *
 * The builder takes the library module, so the same graph can run against
 * another build, as the fixture's generator below does.
 *
 * To regenerate the fixture with a build in `<dist>`:
 *   node test/keyed-state-savepoint-job.mjs <dist>/index.js <file>
 */

/** Keys of each token form, including strings that JSON escapes. */
export const savepointKeys = [
	"plain",
	'quote " and backslash \\',
	"line\nbreak\ttab\u0001",
	"emoji \u{1F600} and lone \ud800 surrogate",
	"",
	0,
	7,
	4_095,
	4_096,
	-3,
	1.5,
	1e21,
	12_345_678_901,
	true,
	null,
	10n,
	["tuple", 1],
	["nested", ["a", 2], { b: true }],
	{ region: "eu", 'odd "key"': 2 },
	new Date(Date.UTC(2024, 0, 2)),
	new Map([["m", 1]]),
	new Set(["s", 2]),
];

/** Map state keys per key, of mixed token forms. */
export const mapStateKeys = ["field", 3, ["pair", 4], { x: "y\n" }];

export function buildKeyedStateJob(flink, { parallelism, probe }) {
	const {
		ListStateDescriptor,
		MapStateDescriptor,
		StreamExecutionEnvironment,
		ValueStateDescriptor,
	} = flink;
	const count = new ValueStateDescriptor("count");
	const seen = new ListStateDescriptor("seen");
	const fields = new MapStateDescriptor("fields");
	const env = new StreamExecutionEnvironment().enableCheckpointing(1_000);
	const events = env
		.fromCollection(
			probe
				? []
				: savepointKeys.flatMap((key, index) => [
						{ key, value: index },
						{ key, value: index + 100 },
					]),
		)
		.uid("events");
	const probes = env
		.fromCollection(
			probe ? savepointKeys.map((key) => ({ key, probe: true })) : [],
		)
		.uid("probes");
	const output = [];
	events
		.union(probes)
		.keyBy((event) => event.key)
		.setParallelism(parallelism)
		.process(() => {
			let countState;
			let seenState;
			let fieldState;
			return {
				open(context) {
					countState = context.getState(count);
					seenState = context.getListState(seen);
					fieldState = context.getMapState(fields);
				},
				processElement(event, context, out) {
					if (event.probe) {
						out.collect({
							key: context.key,
							count: countState.value(),
							seen: seenState.get(),
							fields: mapStateKeys.map((field) => fieldState.get(field)),
						});
						return;
					}
					countState.update((countState.value() ?? 0) + 1);
					seenState.add(event.value);
					for (const [index, field] of mapStateKeys.entries()) {
						fieldState.put(field, event.value * 10 + index);
					}
				},
			};
		})
		.setParallelism(parallelism)
		.uid("keyed-state")
		.forEach((value) => {
			output.push(value);
		});
	return { env, output };
}

/** The state each probe should read back after a restore. */
export function expectedProbe(key) {
	const index = savepointKeys.indexOf(key);
	return {
		count: 2,
		seen: [index, index + 100],
		fields: mapStateKeys.map((_, field) => (index + 100) * 10 + field),
	};
}

if (import.meta.url === `file://${process.argv[1]}`) {
	const [libraryPath, savepointFile] = process.argv.slice(2);
	const { pathToFileURL } = await import("node:url");
	const { resolve } = await import("node:path");
	const flink = await import(pathToFileURL(resolve(libraryPath)).href);
	const jobName = "keyed-state-token-savepoint";
	const { env } = buildKeyedStateJob(flink, { parallelism: 2, probe: false });
	await env.execute(jobName);
	await env.createSavepoint(resolve(savepointFile), jobName);
	console.log(`Wrote ${savepointFile}`);
}
