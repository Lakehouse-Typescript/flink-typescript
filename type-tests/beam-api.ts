import {
	beamSource,
	type BeamEvent,
	type CheckpointableStreamSource,
	StreamExecutionEnvironment,
} from "../src/index.js";

type Order = { id: bigint; amount: number };
declare const collection: {
	iterateEvents(options?: {
		signal?: AbortSignal;
	}): AsyncGenerator<BeamEvent<Order>, unknown, void>;
};
declare const log: Iterable<BeamEvent<Order>>;
const sale: BeamEvent<Order> = {
	kind: "element",
	timestamp: -5,
	value: { id: 9007199254740993n, amount: 5 },
};
const input: CheckpointableStreamSource<Order> = beamSource(collection, {
	replayId: "sales-v1",
});
const env = new StreamExecutionEnvironment();
env.fromSource(input).keyBy((order) => order.id);
env.fromSource(beamSource(log)).map((order) => order.amount);
env
	.fromSource(beamSource([sale, { kind: "watermark", timestamp: 10 }]))
	.map((order) => order.id);
env
	.fromSource(beamSource((signal) => collection.iterateEvents({ signal })))
	.map((order) => order.amount);
// @ts-expect-error A stream of untimed values has no Beam controls.
beamSource([{ id: 0n, amount: 1 }]);
// @ts-expect-error Flink record envelopes use a different event-time convention.
beamSource([{ kind: "record", timestamp: 10, value: 1 }]);
