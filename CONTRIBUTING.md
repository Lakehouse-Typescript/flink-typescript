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

Format the code and run the formatting check, linter, typecheck, and full test
suite before sharing a change:

```sh
npm run format
npm run check
```

`npm run check` runs the formatting check, linter, typecheck, tests,
`npm run check:types`, `npm run check:package`, and `npm run check:docs`. The
types check compiles the API tests in `type-tests/` against the built
declaration files, as users import them. The package check packs the
package as publishing would, installs the tarball into an empty project
outside the repository, and confirms that each entry point imports, a job
runs, and typed code compiles there. The docs check typechecks every example in the README
and `docs/` that imports `flink-typescript`, and runs each example that shows
its output to confirm it prints exactly that.

`npm test` builds the package and checks the test suite against the configured
line, function, and branch coverage thresholds. It also runs the local-table
integration tests against the pinned `iceberg-typescript` development
dependency.
The CI workflow also runs a stream smoke job on Bun 1.4.5 and Deno 2.9.6.

Add focused tests for behavior changes and update the relevant guide when a
public API or execution behavior changes. Keep examples runnable from the
built package.

## Commit messages

Use a conventional prefix that describes the change, such as `feat:`, `fix:`,
`perf:`, or `chore:`.
