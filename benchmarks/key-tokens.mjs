// Measures key tokens, alone and through keyed value state, for unique
// string, number, tuple, and object keys.
//
//   node benchmarks/key-tokens.mjs [candidate-dist] [baseline-dist]
//
// With a baseline, the builds run in interleaved pairs. Results are
// nanoseconds per record. FLINK_TS_KEY_TOKEN_RECORDS sets the key count
// (default 1,000,000), FLINK_TS_KEY_TOKEN_SAMPLES the pairs (default 9).
import { loadBuilds, positiveInteger, runPairs } from "./ab-pairs.mjs";

const records = positiveInteger(
	process.env.FLINK_TS_KEY_TOKEN_RECORDS,
	1_000_000,
	"FLINK_TS_KEY_TOKEN_RECORDS",
);
const samples = positiveInteger(
	process.env.FLINK_TS_KEY_TOKEN_SAMPLES,
	9,
	"FLINK_TS_KEY_TOKEN_SAMPLES",
);
const builds = await loadBuilds({ state: "stream/managed-state.js" });

const keySets = {
	string: Array.from({ length: records }, (_, index) => `customer-${index}`),
	number: Array.from({ length: records }, (_, index) => 10_000 + index * 7),
	tuple: Array.from({ length: records }, (_, index) => [
		`region-${index % 16}`,
		index,
	]),
	object: Array.from({ length: records }, (_, index) => ({
		region: `region-${index % 16}`,
		id: index,
	})),
};

for (const [kind, keys] of Object.entries(keySets)) {
	let checksum;
	await runPairs(
		`keyedValueToken ${kind} keys (ns/record, ${records} unique)`,
		builds,
		({ state }) => {
			const started = performance.now();
			let length = 0;
			for (const key of keys) length += state.keyedValueToken(key).length;
			const elapsed = performance.now() - started;
			if (checksum !== undefined && checksum !== length) {
				throw new Error("The builds produced tokens of different lengths");
			}
			checksum = length;
			return (elapsed * 1e6) / keys.length;
		},
		{ warmups: 1, samples },
	);
	await runPairs(
		`keyed ValueState update ${kind} keys (ns/record, ${records} unique)`,
		builds,
		({ state }) => {
			const backend = new state.KeyedStateBackend();
			const count = backend.getState(
				new state.ValueStateDescriptor("count", 0),
			);
			const started = performance.now();
			for (const key of keys) {
				backend.setCurrentKey(key);
				count.update(count.value() + 1);
			}
			return ((performance.now() - started) * 1e6) / keys.length;
		},
		{ warmups: 1, samples },
	);
}
