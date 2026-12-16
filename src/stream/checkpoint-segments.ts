// Content-defined boundaries let nearby checkpoints reuse bytes even when a
// state value grows or shrinks near the beginning of its serialization.
const minimumSegmentBytes = 64 * 1024;
const maximumSegmentBytes = 1024 * 1024;
const boundaryMask = (1 << 18) - 1;

// A fixed table keeps boundaries stable across processes and releases.
const gear = new Uint32Array(256);
let seed = 0x9e3779b9;
for (let index = 0; index < gear.length; index++) {
	seed ^= seed << 13;
	seed ^= seed >>> 17;
	seed ^= seed << 5;
	gear[index] = seed >>> 0;
}

/** Splits serialized state into deterministic, content-defined segments. */
export function* checkpointSegments(bytes: Uint8Array): Iterable<Uint8Array> {
	let start = 0;
	let hash = 0;
	for (let index = 0; index < bytes.length; index++) {
		hash = ((hash << 1) + gear[bytes[index]!]!) >>> 0;
		const length = index + 1 - start;
		if (
			length >= maximumSegmentBytes ||
			(length >= minimumSegmentBytes && (hash & boundaryMask) === 0)
		) {
			yield bytes.subarray(start, index + 1);
			start = index + 1;
			hash = 0;
		}
	}
	if (start < bytes.length) yield bytes.subarray(start);
}

/** State smaller than this is stored as one chunk. */
export const segmentLargeStateThreshold = maximumSegmentBytes;
