import { deserialize, serialize } from "node:v8";
import { contentDigest } from "./checkpoint-file-io.js";
import type { CheckpointStreamPlan } from "./checkpoint-pending.js";

const marker = "flink-typescript.checkpoint-stream.v1";
const partSize = 1024 * 1024;
const wrappers = ["state", "globalState", "windowState"] as const;

interface StreamSection {
	readonly path: readonly string[];
	readonly parts: readonly string[];
}

interface StreamRoot {
	readonly marker: typeof marker;
	readonly template: unknown;
	readonly sections: readonly StreamSection[];
}

/** Recognizes a stream root even when its manifest reference is missing. */
export function isCheckpointStreamRoot(value: unknown): boolean {
	return (
		value !== null &&
		typeof value === "object" &&
		(value as Partial<StreamRoot>).marker === marker
	);
}

/** Finds the empty maps in the known managed-state snapshot wrappers. */
function sectionPath(
	template: unknown,
	target: Map<string, unknown>,
): string[] {
	const found: string[][] = [];
	function visit(value: unknown, path: string[]): void {
		if (!value || typeof value !== "object" || path.length > 4) return;
		const record = value as Record<string, unknown>;
		if (record.entries === target) found.push([...path, "entries"]);
		for (const key of wrappers)
			if (Object.hasOwn(record, key)) visit(record[key], [...path, key]);
	}
	visit(template, []);
	if (found.length !== 1)
		throw new Error("Checkpoint stream section is not uniquely located");
	return found[0]!;
}

/** Writes independently serialized entries in bounded, content-addressed parts. */
export async function encodeCheckpointStream(
	plan: CheckpointStreamPlan<unknown>,
	write: (bytes: Uint8Array, digest: string) => Promise<void>,
): Promise<{ readonly bytes: Buffer; readonly parts: readonly string[] }> {
	const sections: StreamSection[] = [];
	const allParts: string[] = [];
	try {
		const paths = plan.sections.map((section) =>
			sectionPath(plan.template, section.entries),
		);
		for (const [index, section] of plan.sections.entries()) {
			const parts: string[] = [];
			let frames: Buffer[] = [];
			let size = 0;
			const flush = async () => {
				if (!size) return;
				const bytes = Buffer.concat(frames, size);
				const digest = contentDigest(bytes);
				await write(bytes, digest);
				parts.push(digest);
				allParts.push(digest);
				frames = [];
				size = 0;
			};
			for await (const entry of section.read()) {
				const bytes = serialize(entry);
				if (size && size + bytes.length + 4 > partSize) await flush();
				const header = Buffer.allocUnsafe(4);
				header.writeUInt32BE(bytes.length);
				frames.push(header, bytes);
				size += 4 + bytes.length;
				if (size >= partSize) await flush();
			}
			await flush();
			sections.push({ path: paths[index]!, parts });
		}
		const root: StreamRoot = { marker, template: plan.template, sections };
		return { bytes: serialize(root), parts: allParts };
	} finally {
		for (const section of plan.sections) section.close();
	}
}

function targetMap(
	template: unknown,
	path: readonly string[],
): Map<string, unknown> {
	if (
		!Array.isArray(path) ||
		path.length < 1 ||
		path.length > 5 ||
		path.at(-1) !== "entries" ||
		path
			.slice(0, -1)
			.some((key) => !wrappers.includes(key as (typeof wrappers)[number]))
	)
		throw new Error("Invalid checkpoint stream path");
	let value = template;
	for (const key of path) {
		if (!value || typeof value !== "object" || !Object.hasOwn(value, key))
			throw new Error("Invalid checkpoint stream path");
		value = (value as Record<string, unknown>)[key];
	}
	if (!(value instanceof Map) || value.size !== 0)
		throw new Error("Invalid checkpoint stream target");
	return value as Map<string, unknown>;
}

/** Restores a streamed state, verifying the manifest's complete part list. */
export async function decodeCheckpointStream(
	bytes: Uint8Array,
	expectedParts: readonly string[],
	read: (digest: string) => Promise<Uint8Array>,
): Promise<unknown> {
	return readCheckpointStream(bytes, expectedParts, read, true);
}

/** Verifies a streamed state without retaining its values. */
export async function verifyCheckpointStream(
	bytes: Uint8Array,
	expectedParts: readonly string[],
	read: (digest: string) => Promise<Uint8Array>,
): Promise<void> {
	await readCheckpointStream(bytes, expectedParts, read, false);
}

async function readCheckpointStream(
	bytes: Uint8Array,
	expectedParts: readonly string[],
	read: (digest: string) => Promise<Uint8Array>,
	materialize: boolean,
): Promise<unknown> {
	const { root, targets } = parseCheckpointStream(bytes, expectedParts);
	for (const [index, section] of root.sections.entries()) {
		const target = targets[index]!;
		const seen = new Set<string>();
		for await (const entry of readSection(section, read)) {
			if (materialize ? target.has(entry[0]) : seen.has(entry[0]))
				throw new Error("Invalid checkpoint stream entry");
			if (materialize) target.set(entry[0], entry[1]);
			else seen.add(entry[0]);
		}
	}
	return root.template;
}

/** Builds a one-use view over transferred parts without loading the full state. */
export function openCheckpointStream(
	bytes: Uint8Array,
	expectedParts: readonly string[],
	read: (digest: string) => Promise<Uint8Array>,
	close: () => void,
): CheckpointStreamPlan<unknown> {
	const { root, targets } = parseCheckpointStream(bytes, expectedParts);
	let remaining = root.sections.length;
	if (!remaining) close();
	return {
		template: root.template,
		sections: root.sections.map((section, index) => {
			let closed = false;
			let started = false;
			return {
				entries: targets[index]!,
				async *read() {
					if (closed || started)
						throw new Error("Checkpoint stream section was consumed");
					started = true;
					const seen = new Set<string>();
					for await (const entry of readSection(section, read)) {
						if (seen.has(entry[0]))
							throw new Error("Invalid checkpoint stream entry");
						seen.add(entry[0]);
						yield entry;
					}
				},
				close() {
					if (closed) return;
					closed = true;
					if (--remaining === 0) close();
				},
			};
		}),
	};
}

/** @internal Parses and checks the references in a streamed checkpoint root. */
export function parseCheckpointStream(
	bytes: Uint8Array,
	expectedParts: readonly string[],
): {
	root: StreamRoot;
	targets: Map<string, unknown>[];
} {
	const root = deserialize(bytes) as Partial<StreamRoot> | null;
	if (!root || root.marker !== marker || !Array.isArray(root.sections))
		throw new Error("Invalid checkpoint stream");
	const targets: Map<string, unknown>[] = [];
	const parts: string[] = [];
	for (const section of root.sections) {
		if (
			!section ||
			!Array.isArray(section.parts) ||
			section.parts.some(
				(part: unknown) =>
					typeof part !== "string" || !/^[a-f0-9]{64}$/u.test(part),
			)
		)
			throw new Error("Invalid checkpoint stream parts");
		const target = targetMap(root.template, section.path);
		if (targets.includes(target))
			throw new Error("Duplicate checkpoint stream target");
		targets.push(target);
		for (const part of section.parts) parts.push(part);
	}
	if (
		parts.length !== expectedParts.length ||
		parts.some((part, index) => part !== expectedParts[index])
	)
		throw new Error("Invalid checkpoint stream references");
	return { root: root as StreamRoot, targets };
}

async function* readSection(
	section: StreamSection,
	read: (digest: string) => Promise<Uint8Array>,
): AsyncIterable<readonly [string, unknown]> {
	for (const digest of section.parts) {
		yield* decodeCheckpointPart(await read(digest));
	}
}

/** @internal Reads the entries in one verified checkpoint part. */
export function* decodeCheckpointPart(
	bytes: Uint8Array,
): Iterable<readonly [string, unknown]> {
	const part = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	let offset = 0;
	while (offset < part.length) {
		if (part.length - offset < 4)
			throw new Error("Invalid checkpoint stream frame");
		const length = part.readUInt32BE(offset);
		offset += 4;
		if (length > part.length - offset)
			throw new Error("Invalid checkpoint stream frame");
		const entry: unknown = deserialize(part.subarray(offset, offset + length));
		if (
			!Array.isArray(entry) ||
			entry.length !== 2 ||
			typeof entry[0] !== "string"
		)
			throw new Error("Invalid checkpoint stream entry");
		yield entry as [string, unknown];
		offset += length;
	}
}
