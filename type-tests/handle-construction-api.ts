// Streams, joins, and running jobs come from the API, never from `new`.
// Their constructors are internal, so the published declarations make them
// protected: without that, `new DataStream()` would compile and then fail
// at run time.
import {
	type BroadcastStream,
	ConnectedStreams,
	DataStream,
	DataStreamSink,
	JoinedStreams,
	KeyedStream,
	PatternStream,
	RunningStreamJob,
	TimeWindowedStream,
} from "../src/index.js";
import { RunningRemoteWorkerGroup } from "../src/worker.js";

// @ts-expect-error A data stream comes from an environment or an operator.
new DataStream<number>();
// @ts-expect-error A keyed stream comes from keyBy().
new KeyedStream<string, number>();
// @ts-expect-error Connected streams come from connect().
new ConnectedStreams<number, string>();
// @ts-expect-error Joined streams come from join().
new JoinedStreams<number, string>();
// @ts-expect-error A windowed stream comes from window().
new TimeWindowedStream<string, number>();
// @ts-expect-error A pattern stream comes from CEP.pattern().
new PatternStream<number>();
// @ts-expect-error A sink comes from sinkTo().
new DataStreamSink<number>();
// @ts-expect-error A running job comes from submit().
new RunningStreamJob();
// @ts-expect-error A running group comes from startRemoteWorkerGroup().
new RunningRemoteWorkerGroup();

// A subclass declaration stays valid; constructing it still needs `new`
// from inside the library.
declare const broadcast: BroadcastStream<number>;
export const stream: DataStream<number> = broadcast;
