import type {
	SplitSourceReaderEvent,
	StreamSourceReader,
	StreamSplitEnumerator,
} from "../src/index.js";

// A split reader can announce that a split finished.
export const reader: StreamSourceReader<number, string> = {
	addSplits() {},
	*read(): Iterable<SplitSourceReaderEvent<number>> {
		yield { kind: "record", value: 1, splitId: "a" };
		yield { kind: "split-finished", splitId: "a" };
	},
	snapshotState: () => [],
	restoreState() {},
};

// An enumerator can take back splits that a reader never checkpointed.
export const enumerator: StreamSplitEnumerator<string> = {
	start() {},
	addSplitsBack(splits: readonly string[], subtaskIndex: number) {
		void splits;
		void subtaskIndex;
	},
	snapshotState: () => undefined,
};

// @ts-expect-error split-finished events need a split id.
export const missingSplitId: SplitSourceReaderEvent<number> = {
	kind: "split-finished",
};
