# Contributing

Contributions that improve the streaming API, runtime, documentation, or
examples are welcome.

## Set up the project

Use Node.js 22.15 or later and npm. From the repository root, install the
locked dependencies:

```sh
npm ci
```

## Check a change

Format the code, then run every check before sharing a change:

```sh
npm run format
npm run check
```

`npm run check` runs, in order:

| Step | What it checks |
| --- | --- |
| `npm run format:check` | Biome formatting of `src/`, `test/`, `type-tests/`, `benchmarks/`, and `scripts/`. |
| `npm run lint` | Biome's recommended rules, plus `noFloatingPromises` in `src/` (see [Lint rules](#lint-rules)). |
| `npm run typecheck` | The source, and the API type tests in `type-tests/` against `src/`. |
| `npm run check:structure` | No value-level import cycles between `src/` modules and no function longer than 150 lines ([`scripts/check-structure.mjs`](scripts/check-structure.mjs)). |
| `npm test` | Builds `dist/`, runs `test/**/*.test.mjs` with a package-wide 95% line, function, and branch coverage gate, then a per-file floor of 85% lines and branches ([`scripts/check-coverage.mjs`](scripts/check-coverage.mjs)). |
| `npm run check:types` | Compiles the API type tests against the built declaration files, as users import them. |
| `npm run check:package` | Packs the package as publishing would, installs the tarball into an empty project outside the repository, and confirms that each entry point imports, a job runs, and typed code compiles there. |
| `npm run check:docs` | Typechecks every example in the README and `docs/` that imports `flink-typescript`, and runs each example that shows its output to confirm it prints exactly that. |

CI runs these on Node.js 22.15, 24, and 26 on Linux. On macOS and Windows it runs
`check:structure`, `npm test`, `check:types`, and `check:package`. A job
runs the Iceberg tests, `check:types`, and `check:package` against
iceberg-typescript 0.1.2, the lowest version the package accepts. Bun 1.4.5
and Deno 2.9.6 run a stream smoke test, `scripts/runtime-smoke.mjs`.

Add focused tests for behaviour changes and update the relevant guide when a
public API or execution behaviour changes. Keep examples runnable from the
built package.

### Lint rules

Biome's `nursery/noFloatingPromises` rule is an error in `src/`: await,
return, or `void` every promise, including the result of a callback typed
`MaybePromise`. It is only informational in `src/stream/source-runtime.ts`,
where it misreads two calls to `observeRejection()`, which attaches the
rejection handler itself. Tests and scripts are not checked, because the rule
also reports calls that return no promise there.

## Find your way around `src/`

The package has three entry points, matching the `exports` in
`package.json`: `src/index.ts` (`flink-typescript`), `src/iceberg/index.ts`
(`flink-typescript/iceberg`), and `src/worker.ts`
(`flink-typescript/worker`). Everything else is internal and lives in
`src/stream/` or `src/iceberg/`.

- **API layer.** What jobs are written against.
  - `execution-environment.ts`: `StreamExecutionEnvironment`, `execute()`,
    `submit()`, and savepoints.
  - `data-stream.ts`: `DataStream` and its operators.
  - `keyed-stream.ts`: `KeyedStream`; its rolling aggregations (`reduce()`,
    `sum()`, `min()`, and the others) are in `keyed-aggregations.ts`.
  - `stream-operators.ts`: the per-record code of the one-input operators
    (map, filter, flatMap, timestamps, side outputs, rich functions), which
    `DataStream` and `KeyedStream` register as graph nodes.
  - `windowed-stream.ts`, `connected-streams.ts`, `window-join.ts`,
    `interval-join.ts`, `cep.ts`, `async-io.ts`, `table-api.ts`, and
    `table-sql.ts`: windows, two-input streams, joins, CEP, async I/O,
    and the Table API and SQL.
  - `*process-function.ts`: the process functions.
  - `rich-functions.ts`: rich functions.
  - `managed-state.ts` and `file-spill-state.ts`: state descriptors and
    state backends.
  - `watermarks.ts`, `metrics.ts`, `sinks.ts`, and `builtin-sources.ts`.
  - `types.ts`: stream elements and the source and sink interfaces.
- **Graph.** `graph.ts` builds the job graph from API calls: nodes,
  parallelism and max parallelism, uids, the execution plan, and the graph
  signature that checkpoints are matched against. `worker-scheduler.ts`
  assigns subtasks to worker slots.
- **Runtime.** `execution-attempt.ts` runs one attempt of a job: it wires
  the node streams, fuses chains of single-subtask operators
  (`operator-fusion.ts`), and waits for sinks. `async-iterable.ts` holds the
  iterator plumbing, including the synchronous fast-read protocol
  (`STREAM_FAST_NEXT`). Sources run in `source-runtime.ts`, `source-api.ts`
  (split enumerators and readers), `source-reader-control.ts`, and
  `source-watermarks.ts`, with `watermark-alignment.ts`. Windows run in
  `window-runtime.ts`, keyed operators in `parallel-keyed-operator.ts`, and
  sinks in `sink-runtime.ts`.
- **Exchanges.** `local-exchange.ts` moves records between subtasks in one
  process: keyed, round-robin, broadcast, and custom partitioning. It also
  owns key-group assignment, which is part of the state format.
  `worker-exchange.ts` does the same between workers. `state-rescaling.ts`
  redistributes keyed window and reduce state when parallelism changes.
- **Checkpoints.** `checkpoint-triggers.ts` starts checkpoints and expires
  slow ones. `checkpoint-coordinator.ts` collects acknowledgements. Storage
  is in `checkpoint-storage.ts` (memory and file checkpoint storage, and
  file savepoint storage), `checkpoint-file-format.ts`,
  `checkpoint-file-io.ts`, `checkpoint-generations.ts`, and
  `checkpoint-locks.ts`, with `process-owner.ts` for lock owners.
  `savepoint-runtime.ts` converts checkpoints to savepoints and restores
  them.
- **Workers.** `worker-process.ts` runs local worker groups.
  `worker-entry.ts` is the child-process entry. `worker-group-coordinator.ts`,
  `worker-group-checkpoints.ts`, and `worker-checkpoint.ts` coordinate a
  group and its checkpoints. `worker-network.ts`, `worker-protocol.ts`, and
  `remote-worker.ts` connect workers on other hosts.
- **Connectors.** `stream/kafka-connector.ts` (`kafkaSource()` and
  `kafkaSink()`) and `src/iceberg/`: sources in `sources.ts`; sinks in
  `sinks.ts`, `sink-wap.ts`, `sink-rows.ts`, and `sink-batches.ts`; commit
  progress in `checkpoint.ts`. Connectors describe the client they need with
  their own interfaces instead of importing `kafkajs` or
  `iceberg-typescript`, so those stay optional peer dependencies.

`npm run check:structure -- --verbose` lists the longest functions, which is
useful before adding to one.

## Add an operator

1. Add the method to `DataStream` in `data-stream.ts`, `KeyedStream` in
   `keyed-stream.ts`, or the stream class it belongs to. Document it with
   TSDoc: what it returns, its default operator name, and what it throws.
   Put per-record code in `stream-operators.ts`, as `mapOperator()` is, so
   the stream class only wires the node.
2. Register the node with `this.environment.addTransform(inputId, name,
   transform, options)`; on a `KeyedStream`, use `addKeyedOperator()`, which
   keeps the key partitioning. `transform` turns the input `AsyncIterable` of
   stream elements into the output one. Pass control elements (watermarks,
   checkpoint barriers, watermark status, and side outputs) through unless
   the operator handles them.
3. Choose the options (`TransformNodeOptions` in `graph.ts`):
   `parallelizable` to run one copy per subtask, `inputPartitioner` to keep a
   partitioning set with `keyBy()` or `rebalance()`, and `rescaleState` if
   the operator has checkpoint state that must move when parallelism
   changes. A stateless one-input operator can also give `processElement`,
   and `processElementInPlace` with `processElementInPlaceSync`, so a chain
   of such operators at parallelism 1 is fused into one stream. `map()` and
   `mapSync()` show the pattern. Each form must give the same output; add
   the operator to `test/record-operator-forms.test.mjs`, which runs every
   form on the same input.
4. For a stateful operator, attach its state to each checkpoint barrier
   with `withCheckpointState()` under
   `checkpointStateKey("operator", nodeId, subtaskIndex)`, and read it back
   from `context.restoredState`, as `KeyedStream.reduce()` does. Set a
   `uid()` on it in examples so savepoints can match it. For a new state
   format, consider a savepoint fixture under `test/fixtures/savepoints/`
   so later builds must keep restoring it.
5. Export public types from `src/index.ts`, add API type tests in
   `type-tests/`, and document the operator in the matching guide in
   `docs/`. A new stream class that only the API creates should mark its
   constructor `@internal`: `npm run build` then declares it `protected`
   in `dist/` ([`scripts/seal-internal-constructors.mjs`](scripts/seal-internal-constructors.mjs)),
   so `new` does not compile for users.

## Add a connector

- A source is a `StreamSource` (`types.ts`): a function returning an
  iterable, a `CheckpointableStreamSource` that snapshots and restores its
  position (`ParallelCheckpointableStreamSource` to read in several
  subtasks), or a `SplitStreamSource` with an enumerator and readers
  (`source-api.ts`, described in [docs/streams.md](docs/streams.md)).
  `kafkaSource()` is a checkpointable source, and `icebergTableSource()` a
  parallel one.
- A sink is a `StreamSink` or, for one writer per subtask, a
  `StreamSinkFactory`. For exactly-once output, stage data in
  `prepareCheckpoint()` and publish it in `commitCheckpoint()`, which must
  be idempotent because recovery replays it. Give the sink a stable
  `stateKey`.
- Define the client interface the connector needs instead of importing the
  client library, and add the library as an optional peer dependency with a
  pinned development dependency for tests.
- Test the connector with in-memory fakes of the client, as
  `test/kafka-connector.test.mjs` does. Add an integration test against the
  real library when it can run locally, like
  `test/iceberg-local-table.integration.test.mjs`.
- If the connector has its own entry point, add it to `exports` in
  `package.json` and to `scripts/check-package.mjs`.

## Write tests

Tests are `test/**/*.test.mjs`, run by `node --test` against the built
`dist/`, so run `npm run build` (or `npm test`) after changing `src/`. To
run one file: `npm run build && node --test test/stream.test.mjs`.

- **Behaviour tests come first.** Build a job through the public API
  (`../dist/index.js`) and assert on its outputs, state, and errors. Use
  hard-coded expected values, not values computed by the code under test:
  `test/key-group-assignment.test.mjs` pins key groups that way.
- **Module and coverage tests** import internal modules directly
  (`../dist/stream/*.js`, `../dist/iceberg/*.js`) to test a module's
  contract, as `test/operator-fusion-stream.test.mjs` does for fused
  chains, or to reach error paths and races a job cannot reach easily.
  Files written mainly for the second reason are named
  `*-coverage.test.mjs`. Either way, assert on outputs and errors; a test
  that only executes lines does not protect anything.
- **Close what you open.** A `CheckpointTriggerCoordinator` keeps a timer
  for its checkpoint timeout (10 minutes by default), so a test that creates
  one must call `close()`, in a `finally` block if it can fail. Otherwise
  the test process stays alive until the timer fires. Close sinks,
  sources, worker groups, sockets, and temporary directories the same way.
- **Timing.** The suite runs files in parallel, often on busy machines.
  Wait for events, promises, or polling with a deadline rather than fixed
  sleeps, and keep timeouts generous. If a timing-sensitive test fails,
  run it alone before concluding it is broken.
- **Fixtures.** Files under `test/fixtures/` are inputs that earlier builds
  wrote. `test/fixtures/savepoints/keyed-state-p2.savepoint` guards
  savepoint compatibility: do not regenerate it to make a test pass. Read
  the comment in its generator script first. Worker job modules that tests
  start in child processes are `test/worker-entry-*.mjs` and
  `test/worker-fixture-*.mjs`.
- **Coverage floor.** A new source file needs tests that load it, or
  `scripts/check-coverage.mjs` fails. Raise tests rather than adding an
  exception there; an exception needs a written reason.

## Commit messages

Use a conventional prefix that describes the change, such as `feat:`, `fix:`,
`perf:`, `test:`, `ci:`, or `chore:`. Say what was wrong, what changed, and
how you verified it.

## Release

There is no release workflow; a maintainer publishes from an up-to-date
`main` with npm:

1. Move the entries under `## Unreleased` in `CHANGELOG.md` to a heading
   for the new version, such as `## 0.2.0`, keeping the `Breaking changes`,
   `Added`, `Fixed`, and `Improved` sections.
2. Set the version in `package.json` and `package-lock.json`, for example
   with `npm version minor --no-git-tag-version`, and commit both with the
   changelog.
3. Run `npm run check`. Optionally run `npm pack --dry-run` to see the files
   that will be published (`files` in `package.json`).
4. Run `npm publish`. Its `prepublishOnly` script runs `npm run check`
   again, and `prepack` rebuilds `dist/` from a clean directory.
5. Tag the release commit (`v0.2.0`) and push the tag.
