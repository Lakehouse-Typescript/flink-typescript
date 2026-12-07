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
