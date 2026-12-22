import { deserialize } from "node:v8";
import { contentDigest } from "./checkpoint-file-io.js";

const trailerMagic = Buffer.from("FTSHA256", "ascii");
const digestBytes = 32;
const trailerBytes = trailerMagic.length + digestBytes;

/** Adds a digest of the serialized payload to a checkpoint or savepoint. */
export function sealCheckpointBytes(payload: Uint8Array): Uint8Array {
	return Buffer.concat([
		payload,
		trailerMagic,
		Buffer.from(contentDigest(payload), "hex"),
	]);
}

/** Reads legacy payloads and verifies the digest of sealed payloads. */
export function readCheckpointEnvelope(bytes: Uint8Array): {
	readonly envelope: unknown;
	readonly verified: boolean;
} {
	const buffer = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	const offset = buffer.length - trailerBytes;
	const verified =
		offset >= 0 &&
		buffer.subarray(offset, offset + trailerMagic.length).equals(trailerMagic);
	const payload = verified ? buffer.subarray(0, offset) : buffer;
	if (verified) {
		const expected = buffer
			.subarray(offset + trailerMagic.length)
			.toString("hex");
		if (contentDigest(payload) !== expected)
			throw new Error("Checkpoint digest mismatch");
	}
	return { envelope: deserialize(payload), verified };
}
