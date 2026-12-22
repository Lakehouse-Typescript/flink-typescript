# Security model

A job runs with the permissions of its process. Job modules, user
functions, and connector clients are code you supply, and the package
does not sandbox them. This page covers what the package itself exposes
and what it trusts: the network relay for workers on separate hosts,
checkpoint and state files, and SQL queries.

On this page

- [What each part trusts](#what-each-part-trusts)
- [Authenticate workers](#authenticate-workers)
- [Encrypt worker connections](#encrypt-worker-connections)
- [Limits before a worker registers](#limits-before-a-worker-registers)
- [Registered workers are trusted](#registered-workers-are-trusted)
- [Protect checkpoint and state files](#protect-checkpoint-and-state-files)
- [Run SQL queries](#run-sql-queries)

## What each part trusts

| Part | Trusts | Protection |
| --- | --- | --- |
| Relay from `startRemoteWorkerGroup()` | Every worker that registers | Registration tokens, TLS, and optional client certificates |
| Worker in `runRemoteWorkerModule()` | The relay it connects to | The relay's TLS certificate |
| Local worker groups | The child processes they fork | Node.js IPC channels; no network listener |
| File checkpoint, savepoint, and state storage | Everyone who can write its directory | The file permissions you set |
| SQL bridge | Nothing in the query | A parser and interpreter; no JavaScript evaluation |

`submitJobModule()` and `submitWorkerGroup()` fork child processes that
inherit the parent's environment and talk to it over Node.js IPC. Only
the relay of a remote group listens on the network.

## Authenticate workers

Each worker registers with a token.

- The shared token is the relay's `token` option, or by default 32
  random bytes, base64url-encoded. It is part of `group.endpoint`, so
  pass the endpoint to workers as a secret.
- `workerTokens` maps worker IDs to their own tokens. A listed worker
  registers only with its own token, never with the shared one. Workers
  that are not listed use the shared token, so list every worker to keep
  the shared token from registering any of them. The relay fails to
  start when `workerTokens` names an unknown worker.
- Tokens have 1 to 512 characters and must not be only whitespace.
- The relay hashes the received and expected tokens with SHA-256 and
  compares the digests with `crypto.timingSafeEqual()`, so the time a
  comparison takes reveals neither the token's content nor its length.
- An unknown worker ID and a wrong token get the same rejection,
  `Worker identity or registration token is invalid`. A worker ID that
  is already connected cannot register again.

A worker sends its token in its registration message, so without TLS
the token crosses the network in plaintext.
[Authenticate each worker](workers.md#authenticate-each-worker)

## Encrypt worker connections

The relay binds to `127.0.0.1` by default. It requires `tls` when its
bind host or `advertiseHost` is outside loopback, and requires
`advertiseHost` when it binds to a wildcard address such as `0.0.0.0`.
A worker refuses a plaintext connection to a relay host outside
loopback unless you set `allowInsecure: true`, and rejects `tls` options
for a plaintext endpoint.

- **Server certificate.** A worker verifies the relay's certificate
  with Node.js defaults, unless its `tls` options turn verification off,
  for example with `rejectUnauthorized: false`.
- **Client certificates.** Set `requestCert`, `rejectUnauthorized`, and
  a `ca` in the relay's `tls` options to require them. The relay accepts
  any certificate that the `ca` signed and does not match certificates
  to worker IDs. The tokens tie a connection to one worker, so use
  `workerTokens` with client certificates.
- **Handshake bound.** The relay drops a TLS handshake that does not
  finish within 10 seconds. Set `tls.handshakeTimeout` to change it. A
  failed or timed-out handshake closes the connection.
- **Other TLS settings.** The relay passes `tls` to Node.js
  `tls.createServer()`, so protocol versions and ciphers follow Node.js
  defaults unless you set them.

### Loopback names

Loopback means the host name `localhost`, `::1`, or an address of the
form `127.x.x.x`. The check compares the name; it does not resolve it.
The relay then listens on, and a worker connects to, whatever address
the operating system resolves `localhost` to, through the hosts file or
DNS. Where `localhost` resolves to an address outside loopback, a relay
bound to `localhost` listens there without TLS. Use `127.0.0.1` or `::1`
to be sure.

A loopback relay is still reachable by every user and process on the
host. Its token is what keeps them out.

## Limits before a worker registers

Until a connection registers a worker, the relay limits what it can
send and how long it can wait.

| Limit | Value |
| --- | --- |
| Message frame size | 16 KiB, or `maxFrameBytes` if smaller. Only JSON frames are accepted; a structured (v8) frame closes the connection. |
| Registration message | Exactly `type`, `protocolVersion`, `workerId` (1 to 1,024 characters), and `token` (up to 512 characters). |
| TLS handshake | 10 seconds by default, `tls.handshakeTimeout` |
| Registration deadline | 5 seconds after the connection is accepted and its handshake finishes |
| Waiting connections | `maxUnauthenticatedConnections`, `max(16, 2 × worker count)` by default |
| Waiting connections per address | Half of the waiting connections, rounded up |
| Open connections | Worker count plus `maxUnauthenticatedConnections`, set as the server's `maxConnections` |
| Group registration | Every worker within `registrationTimeoutMs`, 60 seconds by default, or the group fails |
| Failed registrations | 20 per address and 200 across the relay in each 60-second window |

Once a failed-registration limit is reached, new registrations in that scope
can proceed in the next window. Use long, randomly generated tokens and TLS
when connecting across hosts.

A connection counts as waiting from the moment the relay accepts it,
including during its TLS handshake. The relay never turns a new
connection away while it is under the open connection limit. When one
address already holds its share of the waiting connections, the relay
closes that address's oldest waiting connection; when every waiting slot
is taken, it closes the oldest waiting connection of the address that
holds the most. Heartbeats start once a worker registers. The relay
keeps listening until the group ends.
[Connection details](workers.md#connect-workers-on-separate-hosts)

## Registered workers are trusted

Registration, with a client certificate when you require one, is the
only check. After it, the relay treats the worker as part of the job:

- **Large structured messages.** The worker may send frames of up to
  `maxFrameBytes`, 64 MiB by default, which the relay decodes with the
  Node.js v8 deserializer. That includes the worker's final result. The
  relay forwards the worker's records and checkpoint messages to other
  workers, which decode them the same way.
- **Messages for the group.** The relay checks the message types a
  worker may send, and that exchange and source messages come from the
  worker they name. Only worker 0 may send checkpoint triggers,
  completions, and aborts. Within those rules a worker can send records
  to any exchange input, acknowledge or fail checkpoints, and fail the
  group. Savepoints are requested from worker 0, and a savepoint reply
  from any other worker fails the group.
- **Certificates.** A client certificate is not bound to a worker ID,
  so one worker's certificate and another worker's token register that
  other worker.

Workers trust the relay in turn. It assigns the schedule, forwards every
other worker's messages, can cancel the job, and can ask worker 0 to
write a savepoint to any path that the worker process can write. The
relay never sends code: each worker imports the job module from its
own `modulePath`.

## Protect checkpoint and state files

The package reads checkpoints, savepoints, and spilled state back with
the Node.js v8 deserializer, and restores what it reads into the job:
source positions, operator and keyed state, and the pending sink
commits that recovery passes to `commitCheckpoint()`. Whoever can write
these files controls the state a job restores, so treat their
directories as trusted input.

- **Integrity, not authenticity.** `FileCheckpointStorage` stores each
  state value as a chunk named by its SHA-256 digest, and checks every
  chunk against the digest when it restores. This detects damaged or
  truncated files, not deliberate changes: anyone who can write the
  directory can write a new chunk and a manifest that names it.
  Manifests name chunks only by hex digest, so a manifest cannot point
  outside the chunk directory. Current manifests and savepoints also carry
  a SHA-256 digest of the serialized payload. Older files are checked for
  structure and any available chunk digests.
- **File permissions.** Checkpoint manifests and chunks, savepoint files,
  and lock files are created with mode `0600`, readable and writable by
  the owner only. The stores write them to a temporary file with a
  random name, opened exclusively so that an existing file or link at
  that path fails the write, and then link or rename it into place. The
  `<job>.checkpoint.previous` backup is written the same way, so a link
  at its path is replaced rather than followed. The stores create
  missing directories with mode `0700`, subject to the process umask; a
  directory that already exists keeps its mode. Create the checkpoint
  and savepoint directories yourself, owned by the job's user and closed
  to others, when other users can write to the parent directory.
- **File names.** The checkpoint store names a job's files after the
  URL-encoded job name, so a job name cannot leave the directory.
  Savepoint paths are used as given, resolved against the working
  directory.
- **Spilled state.** `FileSpillStateBackend` creates its directories with
  mode `0700` and its files with mode `0600`. The checkpointed Iceberg
  sinks spill large batches to a new directory, created with mode
  `0700`, under `temporaryDirectory`, which defaults to the operating
  system's temporary directory.

### Lock files

`FileCheckpointStorage` coordinates writers through lock files: a
`<job>.checkpoint.save-lock` next to the checkpoint, and `.gc-lock` and
`.writer-*.lock` files in the chunk directory. A lock records the
holder's process ID, host name, process start time, and a random token.
The locks coordinate cooperating processes; they do not keep out anyone
who can write the directory. Such a user can delete a lock, letting two
writers run at once, or create one that names another host, which makes
saves wait and then fail after 60 seconds, because a lock from another
host is never removed automatically. Later saves remove temporary files
that an interrupted save left behind for more than 10 minutes.
[Shared storage](workers.md#share-checkpoint-storage-between-hosts)

## Run SQL queries

`sqlQuery()` parses one `SELECT` statement, with an optional `WHERE`
clause, and runs it with a small interpreter. It never evaluates the
query as JavaScript; the package has no `eval()` or `Function`
constructor calls.

- **Own properties only.** A column reads a row's own property, so
  names such as `constructor`, `toString`, or `__proto__` read a value
  only when the row has that own property, and read as SQL NULL
  otherwise.
- **`__proto__` as a column or alias.** Projected rows get each column
  with `Object.defineProperty()`, so a column or alias named
  `__proto__` becomes an ordinary own property and never changes the
  row's prototype.
- **View columns are not access control.** A view's `columns` make
  queries that name other columns fail, but `SELECT *` returns rows with
  every property they have. Register views over only the data a query's
  author may read.
- **Size limits.** A `WHERE` clause may nest parentheses and `NOT` at
  most 100 levels deep, and `sqlQuery()` rejects a deeper one with a
  `TableQueryError`. Chains of `AND` and `OR` are evaluated in a loop,
  so their length is bounded only by memory; bound the length of
  queries you accept from others.
- **Regular expressions.** SQL regex functions use RE2 for general patterns,
  which keeps matching time linear in the input length for a fixed pattern.
  Repeated searches also have a work limit. Simple literal lookarounds,
  boundaries, and single-character patterns use a separate fast path.

`Table.selectColumns()` also defines columns as own properties and
reads only a row's own properties, so a `__proto__` column is copied as
data.
