import assert from "node:assert/strict";
import test from "node:test";
import { fileURLToPath } from "node:url";
import * as flink from "../dist/index.js";
import { keyedValueToken } from "../dist/stream/managed-state.js";
import {
	buildKeyedStateJob,
	expectedProbe,
	savepointKeys,
} from "./keyed-state-savepoint-job.mjs";

/**
 * The key encoder as it was at commit 361c51b. Key tokens are persisted in
 * checkpoints and savepoints and compared across worker processes, so the
 * current encoder preserves these tokens except for a single-hole array,
 * which previously collided with an empty array.
 */
function referenceToken(value) {
	return referenceEncode(value, new Set());
}

function referenceEncode(key, ancestors) {
	if (key === null) return "null";
	switch (typeof key) {
		case "undefined":
			return "undefined";
		case "boolean":
			return `boolean:${key}`;
		case "string":
			return `string:${JSON.stringify(key)}`;
		case "bigint":
			return `bigint:${key.toString()}`;
		case "number":
			if (Number.isNaN(key)) return "number:NaN";
			if (key === Number.POSITIVE_INFINITY) return "number:+Infinity";
			if (key === Number.NEGATIVE_INFINITY) return "number:-Infinity";
			if (Object.is(key, -0)) return "number:0";
			return `number:${key}`;
		case "symbol":
		case "function":
			throw new TypeError("Stream keys must be deterministic cloneable values");
	}
	if (ancestors.has(key)) {
		throw new TypeError("Stream keys must not contain cycles");
	}
	if (key instanceof Date) {
		return `date:${Number.isNaN(key.getTime()) ? "invalid" : key.toISOString()}`;
	}
	ancestors.add(key);
	try {
		if (Array.isArray(key)) {
			if (key.length === 1 && !(0 in key)) return "array:[hole]";
			return `array:[${key.map((item) => referenceEncode(item, ancestors)).join(",")}]`;
		}
		if (key instanceof Map) {
			const entries = [...key]
				.map(
					([entryKey, item]) =>
						`${referenceEncode(entryKey, ancestors)}=>${referenceEncode(item, ancestors)}`,
				)
				.sort();
			return `map:{${entries.join(",")}}`;
		}
		if (key instanceof Set) {
			const entries = [...key]
				.map((item) => referenceEncode(item, ancestors))
				.sort();
			return `set:{${entries.join(",")}}`;
		}
		const prototype = Object.getPrototypeOf(key);
		if (prototype !== Object.prototype && prototype !== null) {
			throw new TypeError(
				"Stream object keys must be plain objects or supported collections",
			);
		}
		const entries = Object.keys(key)
			.sort()
			.map(
				(name) =>
					`${JSON.stringify(name)}:${referenceEncode(key[name], ancestors)}`,
			);
		return `object:{${entries.join(",")}}`;
	} finally {
		ancestors.delete(key);
	}
}

/** A deterministic pseudo-random source, so failures reproduce. */
function random(seed) {
	let state = seed >>> 0;
	return () => {
		state = (state * 1_664_525 + 1_013_904_223) >>> 0;
		return state / 2 ** 32;
	};
}

const characterPool = [
	..."azAZ09 -_:,=>[]{}'`",
	'"',
	"\\",
	"\n",
	"\t",
	"\u0000",
	"\u001f",
	"\u007f",
	" ",
	"é",
	"\ud800",
	"\udfff",
	"\u{1F600}",
];

function randomString(next) {
	let text = "";
	const length = Math.floor(next() * 12);
	for (let index = 0; index < length; index += 1) {
		text += characterPool[Math.floor(next() * characterPool.length)];
	}
	return text;
}

function randomPrimitive(next) {
	switch (Math.floor(next() * 9)) {
		case 0:
			return randomString(next);
		case 1:
			return Math.floor(next() * 10_000) - 1_000;
		case 2:
			return (next() - 0.5) * 10 ** Math.floor(next() * 40 - 20);
		case 3:
			return [
				0,
				-0,
				Number.NaN,
				Number.POSITIVE_INFINITY,
				Number.NEGATIVE_INFINITY,
				4_095,
				4_096,
				Number.MAX_SAFE_INTEGER + 2,
				5e-324,
			][Math.floor(next() * 9)];
		case 4:
			return next() < 0.5;
		case 5:
			return BigInt(Math.floor(next() * 1e9)) * (next() < 0.5 ? -1n : 1n);
		case 6:
			return null;
		case 7:
			return undefined;
		default:
			return `key-${Math.floor(next() * 1e6)}`;
	}
}

function randomKey(next, depth = 0) {
	const choice = Math.floor(next() * (depth > 2 ? 1 : 7));
	if (choice === 0) return randomPrimitive(next);
	const size = Math.floor(next() * 4);
	const items = () =>
		Array.from({ length: size }, () => randomKey(next, depth + 1));
	switch (choice) {
		case 1:
		case 2:
			return items();
		case 3: {
			const sparse = items();
			sparse.length += 2;
			sparse[sparse.length - 1] = randomPrimitive(next);
			return sparse;
		}
		case 4:
			return new Map(items().map((item) => [item, randomKey(next, depth + 1)]));
		case 5:
			return new Set(items());
		default: {
			const object = next() < 0.2 ? Object.create(null) : {};
			for (let index = 0; index < size; index += 1) {
				object[randomString(next)] = randomKey(next, depth + 1);
			}
			return object;
		}
	}
}

test("key tokens match the persisted token format for generated keys", () => {
	const next = random(20_241_209);
	for (let index = 0; index < 20_000; index += 1) {
		const key = randomKey(next);
		assert.equal(keyedValueToken(key), referenceToken(key), String(index));
	}
});

test("key tokens match the persisted token format for edge cases", () => {
	const shared = { shared: 1 };
	const holes = [1, 2, 3];
	delete holes[1];
	const trailingHole = [1, 2];
	trailingHole.length = 4;
	const keys = [
		...savepointKeys,
		"",
		'"',
		"\\",
		"  ",
		"😀",
		"\ude00\ud83d",
		-0,
		0,
		4_095,
		4_096,
		-1,
		0.1,
		Number.MAX_VALUE,
		Number.MIN_VALUE,
		holes,
		trailingHole,
		[],
		[undefined],
		Object.assign([null, undefined], { 3: "x" }),
		[[]],
		[shared, shared],
		{ [Symbol("ignored")]: 1, visible: 2 },
		{ "": "", '"': "\\" },
		new Date(Number.NaN),
		new Map(),
		new Set(),
	];
	for (const key of keys) {
		assert.equal(keyedValueToken(key), referenceToken(key));
	}
});

test("key token errors are unchanged", () => {
	const cyclicArray = [];
	cyclicArray.push(cyclicArray);
	const cyclicObject = { inner: {} };
	cyclicObject.inner.outer = cyclicObject;
	const keys = [
		Symbol("x"),
		() => 1,
		[1, Symbol("x")],
		{ a: () => 1 },
		new Map([[Symbol("x"), 1]]),
		cyclicArray,
		cyclicObject,
		[new (class Custom {})()],
		/x/u,
	];
	for (const key of keys) {
		let expected;
		try {
			referenceToken(key);
		} catch (error) {
			expected = error;
		}
		assert.ok(expected, "the reference encoder rejects the key");
		assert.throws(
			() => keyedValueToken(key),
			(error) =>
				error.constructor === expected.constructor &&
				error.message === expected.message,
		);
	}
});

const fixture = fileURLToPath(
	new URL("./fixtures/keyed-state-token-savepoint.bin", import.meta.url),
);

for (const parallelism of [2, 3]) {
	test(`keyed state saved by the 361c51b build restores at parallelism ${parallelism}`, async () => {
		const { env, output } = buildKeyedStateJob(flink, {
			parallelism,
			probe: true,
		});
		env.restoreFromSavepoint(fixture);
		await env.execute("keyed-state-token-savepoint");
		assert.equal(output.length, savepointKeys.length);
		for (const key of savepointKeys) {
			const token = referenceToken(key);
			const probe = output.find((entry) => referenceToken(entry.key) === token);
			assert.ok(probe, `probe for ${token}`);
			const { key: _key, ...state } = probe;
			assert.deepEqual(state, expectedProbe(key), token);
		}
	});
}
