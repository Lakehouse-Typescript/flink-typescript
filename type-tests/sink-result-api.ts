import {
	collectSink,
	type DataStreamSink,
	type SinkFactoryValue,
	StreamExecutionEnvironment,
	type StreamRecord,
	type StreamSinkFactory,
} from "../src/index.js";

type Equal<A, B> =
	(<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
		? true
		: false;
function expectType<T extends true>(_value?: T): void {}

const environment = new StreamExecutionEnvironment();
const numbers = environment.fromElements(1, 2, 3);

const collected = numbers.sinkTo(collectSink<number>());
expectType<
	Equal<
		typeof collected,
		DataStreamSink<number, readonly StreamRecord<number>[]>
	>
>();

const counting: StreamSinkFactory<number, number> = {
	createWriter() {
		return {
			async write(records) {
				let count = 0;
				for await (const _record of records) count += 1;
				return count;
			},
		};
	},
};
const counted = numbers.keyBy((value) => value % 2).sinkTo(counting);
expectType<
	Equal<typeof counted, DataStreamSink<number, SinkFactoryValue<number>>>
>();

const result = await environment.execute("typed-sink-results");
const records: readonly StreamRecord<number>[] = collected.valueFrom(result);
const doubled: number[] = records.map(({ value }) => value * 2);
const counts: number | readonly number[] = counted.valueFrom(result);
void doubled;
void counts;

// @ts-expect-error a collect sink of numbers does not hold strings.
const wrong: readonly StreamRecord<string>[] = collected.valueFrom(result);
void wrong;
