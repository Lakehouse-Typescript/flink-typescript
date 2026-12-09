import type { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { deserialize, serialize } from "node:v8";

export type AppendRows<T> =
	| Iterable<T, unknown, unknown>
	| AsyncIterable<T, unknown, unknown>;

/**
 * Snapshot a sink row as plain data, as the structured clone algorithm with
 * Node's `v8` serializer does: class instances become plain objects with
 * their own enumerable properties, and prototype getters and methods vanish.
 */
export function serializeCheckpointRow(row: object): Buffer {
	try {
		return serialize(row);
	} catch (cause) {
		throw new TypeError(
			"Iceberg sink rows must contain only structured-cloneable values",
			{ cause },
		);
	}
}

export function snapshotCheckpointRow<T extends object>(row: T): T {
	return deserialize(serializeCheckpointRow(row)) as T;
}

export async function hashBatch<T extends object>(
	rows: AppendRows<T>,
	formatVersion: 3 | 4,
	signal: AbortSignal,
): Promise<{ readonly hash: string; readonly rowCount: number }> {
	if (formatVersion === 3) {
		const rowHashes: string[] = [];
		for await (const row of rows) {
			signal.throwIfAborted();
			rowHashes.push(
				createHash("sha256").update(stableSerialize(row)).digest("hex"),
			);
		}
		rowHashes.sort(compareStrings);
		const hash = createHash("sha256");
		for (const rowHash of rowHashes) hash.update(rowHash).update("\n");
		return { hash: hash.digest("hex"), rowCount: rowHashes.length };
	}

	const modulus = 1n << 256n;
	const mask = modulus - 1n;
	let sum = 0n;
	let xor = 0n;
	let count = 0n;
	for await (const row of rows) {
		signal.throwIfAborted();
		const rowHash = BigInt(
			`0x${createHash("sha256").update(stableSerialize(row)).digest("hex")}`,
		);
		sum = (sum + rowHash) & mask;
		xor ^= rowHash;
		count += 1n;
	}
	if (count === 0n) {
		throw new Error("Iceberg checkpoint batches must contain at least one row");
	}
	const hash = createHash("sha256")
		.update(
			`v4:${count}:${sum.toString(16).padStart(64, "0")}:${xor.toString(16).padStart(64, "0")}`,
		)
		.digest("hex");
	return { hash, rowCount: Number(count) };
}

export function stableSerialize(
	value: unknown,
	ancestors = new Set<object>(),
): string {
	if (value === null) {
		return "null";
	}
	if (value === undefined) {
		return "undefined";
	}
	switch (typeof value) {
		case "boolean":
			return value ? "boolean:true" : "boolean:false";
		case "string":
			return `string:${JSON.stringify(value)}`;
		case "bigint":
			return `bigint:${value.toString()}`;
		case "number":
			if (Number.isNaN(value)) {
				return "number:NaN";
			}
			if (value === Number.POSITIVE_INFINITY) {
				return "number:+Infinity";
			}
			if (value === Number.NEGATIVE_INFINITY) {
				return "number:-Infinity";
			}
			return `number:${Object.is(value, -0) ? "-0" : value.toString()}`;
		case "object":
			return stableSerializeObject(value, ancestors);
		default:
			throw new TypeError(
				`Iceberg checkpoint rows cannot contain ${typeof value}`,
			);
	}
}

function stableSerializeObject(value: object, ancestors: Set<object>): string {
	if (ancestors.has(value)) {
		throw new TypeError(
			"Iceberg checkpoint rows cannot contain circular values",
		);
	}
	ancestors.add(value);
	try {
		if (value instanceof Date) {
			if (Number.isNaN(value.getTime())) {
				throw new TypeError(
					"Iceberg checkpoint rows cannot contain invalid dates",
				);
			}
			return `date:${value.toISOString()}`;
		}
		if (ArrayBuffer.isView(value)) {
			const bytes = new Uint8Array(
				value.buffer,
				value.byteOffset,
				value.byteLength,
			);
			const type = value.constructor.name;
			return `view:${type}:${Array.from(bytes).join(",")}`;
		}
		if (value instanceof ArrayBuffer) {
			return `array-buffer:${Array.from(new Uint8Array(value)).join(",")}`;
		}
		if (Array.isArray(value)) {
			const entries = value.map((item) => stableSerialize(item, ancestors));
			return `array:${JSON.stringify(entries)}`;
		}
		if (value instanceof Map) {
			const entries = [...value]
				.map(([key, entry]) =>
					JSON.stringify([
						stableSerialize(key, ancestors),
						stableSerialize(entry, ancestors),
					]),
				)
				.sort(compareStrings);
			return `map:${JSON.stringify(entries)}`;
		}
		if (value instanceof Set) {
			const entries = [...value]
				.map((entry) => stableSerialize(entry, ancestors))
				.sort(compareStrings);
			return `set:${JSON.stringify(entries)}`;
		}
		const prototype = Object.getPrototypeOf(value) as {
			readonly constructor?: { readonly name?: string };
		} | null;
		const type =
			prototype === null
				? "null-prototype"
				: prototype === Object.prototype
					? "object"
					: (prototype.constructor?.name ?? "object");
		const fields = Object.keys(value)
			.sort(compareStrings)
			.map(
				(key) =>
					[
						key,
						stableSerialize((value as Record<string, unknown>)[key], ancestors),
					] as const,
			);
		return `object:${JSON.stringify([type, fields])}`;
	} finally {
		ancestors.delete(value);
	}
}

export function compareStrings(left: string, right: string): number {
	return left < right ? -1 : 1;
}
