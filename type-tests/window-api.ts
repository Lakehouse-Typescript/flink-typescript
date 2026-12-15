import {
	StreamExecutionEnvironment,
	type AggregateFunction,
	type DataStream,
	type ProcessWindowContext,
	type ProcessWindowFunction,
} from "../src/index.js";

type Event = { key: number; value: number };
const environment = new StreamExecutionEnvironment();
const singleWindow = environment
	.fromElements<Event>({ key: 1, value: 2 })
	.keyBy((event) => event.key)
	.windowTumbling(1_000);
const processor: ProcessWindowFunction<Event, number, number> = {
	process(_key, _context: ProcessWindowContext<number>, _events, output) {
		output.collect(1);
	},
};
const aggregateFunction: AggregateFunction<Event, number, number> = {
	createAccumulator: () => 0,
	add: (event, accumulator) => accumulator + event.value,
	merge: (previous, current) => previous + current,
	getResult: (accumulator) => accumulator,
};
const aggregateProcessor: ProcessWindowFunction<number, number, number> = {
	process(_key, _context, values, output) {
		output.collect([...values].reduce((total, value) => total + value, 0));
	},
};

singleWindow.process(processor);
singleWindow.reduce((previous, _current) => previous, processor);
const reducedRecord: DataStream<Event> = singleWindow.reduce(
	(previous, _current) => previous,
);
const reducedRecordSync: DataStream<Event> = singleWindow.reduceSync(
	(previous, _current) => previous,
);
singleWindow.aggregate(aggregateFunction, aggregateProcessor);
const parallelWindow = singleWindow.setParallelism(2);
parallelWindow.process(() => processor);
parallelWindow.reduce(
	(previous, _current) => previous,
	() => processor,
);
parallelWindow.aggregate(aggregateFunction, () => aggregateProcessor);
void reducedRecord;
void reducedRecordSync;
// @ts-expect-error Parallel window processors are created per subtask.
parallelWindow.process(processor);
// @ts-expect-error Parallel window processors are created per subtask.
parallelWindow.reduce((previous, _current) => previous, processor);
// @ts-expect-error Parallel window processors are created per subtask.
parallelWindow.aggregate(aggregateFunction, aggregateProcessor);

// setParallelism returns a new stream; the stream it was called on keeps
// parallelism 1 at run time, as its type says.
const resizedWindow = singleWindow.setParallelism(4);
singleWindow.process(processor);
resizedWindow.process(() => processor);
// @ts-expect-error Parallel window processors are created per subtask.
resizedWindow.process(processor);
// @ts-expect-error Builders that return the stream keep its parallelism.
resizedWindow.allowedLateness(10).process(processor);
parallelWindow.setParallelism(1).process(processor);
const runtimeParallelism: number = 2;
// @ts-expect-error A parallelism known only at run time needs a factory.
singleWindow.setParallelism(runtimeParallelism).process(processor);

// A keyed stream's parallelism carries into its windows, so a shared
// processor is only accepted at parallelism 1.
const events = environment.fromElements<Event>({ key: 1, value: 2 });
const parallelKeyed = events.keyBy((event) => event.key).setParallelism(3);
parallelKeyed.windowTumbling(1_000).process(() => processor);
parallelKeyed.windowSliding(1_000, 500).process(() => processor);
parallelKeyed.windowCumulating(1_000, 250).process(() => processor);
parallelKeyed
	.windowCumulatingProcessingTime(1_000, 250, 10)
	.process(() => processor);
parallelKeyed.windowSession(1_000).process(() => processor);
// @ts-expect-error Parallel window processors are created per subtask.
parallelKeyed.windowTumbling(1_000).process(processor);
// @ts-expect-error Parallel window processors are created per subtask.
parallelKeyed.windowSession(1_000).process(processor);
const rekeyed = parallelKeyed.keyBy((event) => event.value);
// @ts-expect-error Re-keying keeps the parallelism.
rekeyed.windowTumbling(1_000).process(processor);
const runtimeKeyed = events
	.keyBy((event) => event.key)
	.setParallelism(runtimeParallelism);
// @ts-expect-error A parallelism known only at run time needs a factory.
runtimeKeyed.windowTumbling(1_000).process(processor);
events
	.keyBy((event) => event.key)
	.setParallelism(1)
	.windowTumbling(1_000)
	.process(processor);
parallelKeyed.windowTumbling(1_000).setParallelism(1).process(processor);
