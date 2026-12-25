export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Emits 0 to length - 1 and restores its position; `gate` runs before each. */
export function positionSource(length, gate = () => {}) {
	let cursor = { position: 0 };
	return {
		supportsRestore: true,
		restoreState(state) {
			cursor = { position: state ?? 0 };
		},
		snapshotState: () => cursor.position,
		open() {
			// An outstanding read may finish after the next attempt restores.
			const own = cursor;
			return (async function* () {
				while (own.position < length) {
					await gate(own.position);
					yield own.position++;
				}
			})();
		},
	};
}

/** Stages records per checkpoint and adds them to `committed` once. */
export function transactionalSink(
	committed,
	beforePrepare = () => {},
	name = "transactional",
) {
	let staged = [];
	let lastCheckpointId = 0n;
	return {
		name,
		stateKey: name,
		open() {
			staged = [];
		},
		async write(records) {
			for await (const { value } of records) staged.push(value);
			return 0;
		},
		async prepareCheckpoint(barrier) {
			const prepared = staged;
			staged = [];
			await beforePrepare(barrier, prepared);
			return prepared;
		},
		commitCheckpoint(barrier, prepared) {
			if (barrier.checkpointId <= lastCheckpointId) return;
			lastCheckpointId = barrier.checkpointId;
			committed.push(...prepared);
		},
	};
}
