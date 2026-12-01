# Quarry CLI Contract

This document defines the **CLI surface** and **read-only guarantees** for
Quarry. It defines the command topology, required invariants, and the
request/response shapes exposed by the runtime.

This is a contract document. Implementations must conform.

---

## Scope

- Defines CLI invariants and non-goals.
- Defines command topology and required subcommands.
- Defines output format selection and rendering rules.
- Defines request/response shapes for CLI-visible operations.

Non-goals:
- Does not define executor behavior.
- Does not define ingestion policy implementation details.
- Does not define storage layouts (see [CONTRACT_LODE.md](CONTRACT_LODE.md)).

---

## Invariants

- The CLI is the **only execution entrypoint**.
- All commands except `run`, `init`, `index rebuild`, and `prune` are
  **read-only** with respect to execution, datasets, and persisted state.
  `init` only creates the files of a script project in its target
  directory: it never overwrites a file and never touches storage (§init).
  `index rebuild` only creates backfilled run records: it never
  overwrites a record and never writes or deletes partition data
  (§index rebuild). `prune` only deletes whole runs that its flags select
  (§prune).
- `debug` commands are read-only.
- The CLI talks **only** to the Go runtime.
- The executor never exposes CLI surfaces.
- No command starts a long-running background process.
- No scheduler or control-plane commands are permitted.

---

## Command Topology

```
quarry
├─ run
├─ init
├─ inspect
│  └─ run <run-id>
├─ stats
│  └─ metrics
├─ list
│  ├─ runs
│  ├─ events
│  └─ artifacts
├─ read
│  └─ artifact
├─ index
│  └─ rebuild
├─ prune
├─ debug
│  └─ resolve proxy <pool>
└─ version
```

Forbidden commands:
- `status`
- `admin`
- `control`
- `serve`

---

## Output and Rendering

All `inspect`, `stats`, and `list` commands share the same output contract.

### Supported Formats

- `json` (canonical, stable)
- `table` (human-readable)
- `yaml` (debugging and config inspection)

### Format Selection Rules

- If output is a TTY, default to `table`.
- If output is not a TTY, default to `json`.
- A user-specified `--format` always overrides defaults.
- Invalid formats are errors.

### Shared Flags

- `--format=json|table|yaml`
- `--no-color` (affects table output only)

Rendering is centralized. Command handlers must not implement custom
formatting logic.

---

## `run` (execution)

The `quarry run` command is the **only** command that executes work.
It must conform to [CONTRACT_RUN.md](CONTRACT_RUN.md) and emit observability defined by
[CONTRACT_EMIT.md](CONTRACT_EMIT.md) and [CONTRACT_POLICY.md](CONTRACT_POLICY.md).

No other command may initiate or control execution.

### Exit Codes

The `run` command exit code is determined by execution outcome, and for a `success`
also by whether the run's records are confirmed in storage
([CONTRACT_RUN.md](CONTRACT_RUN.md) §Failure Semantics):

| Exit Code | OutcomeStatus | Meaning |
|-----------|---------------|---------|
| 0 | `success` | Run completed successfully, with its records confirmed |
| 4 | `success` | Run completed successfully, without its records confirmed |
| 1 | `script_error` | Script emitted `run_error` |
| 2 | `executor_crash` | Executor crashed or exited abnormally |
| 3 | `policy_failure` | Ingestion policy failed (non-retryable) |
| 3 | `version_mismatch` | SDK/CLI contract version mismatch (non-retryable) |
| 4 | `storage_error` | A sink failed to persist the run's events (retryable) |
| 5 | `deadline_exceeded` | The runtime stopped the run at its deadline (retryable) |

The outcomes `policy_failure` and `version_mismatch` share exit code 3 because both
are non-retryable configuration errors that cannot be resolved by re-running.
Exit code 4 means that storage did not confirm what the run produced, which is
often transient. It covers `storage_error` and a `success` without confirmed records.
The events and records of either may be persisted, so a caller that must not
extract twice reads the run before it retries. The exit report
tells the two apart by `outcome`. A failed run keeps the exit code of its outcome,
whether or not its records are confirmed. In a fan-out, the root run alone
determines the exit code.
The outcome `deadline_exceeded` has its own exit code, so a caller can tell a
run that its own `--max-duration` stopped from a crash.

### Structured Exit Report

The `quarry run` command supports an optional `--report` flag that writes a structured
JSON report on exit, making every run machine-auditable.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--report` | string | | Path to write JSON report on exit (use `-` for stderr) |

**Semantics:**
- The report is written after metrics persistence and adapter notification.
- The report JSON structure is documented in [CONTRACT_RUN.md](CONTRACT_RUN.md) §Structured Exit Report.
- `--report -` writes the report to stderr (useful for piping/capturing).
- Report write failures are logged to stderr as warnings and do not affect
  the run exit code.
- The `exit_code` field in the report matches the process exit code.

### Dry-Run Validation

The `quarry run` command supports a `--dry-run` flag that validates script loadability
without executing a run. No browser is launched, no storage is written,
and no policy/proxy/adapter config is required.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--dry-run` | bool | `false` | Validate script loadability only |

**Semantics:**
- When `--dry-run` is set, `--source`, `--storage-backend`, and `--storage-path`
  are not required. Only `--script` and `--run-id` are required.
- The executor is spawned in `--validate` mode, which loads the script module
  (including `--resolve-from` ESM hook registration if configured), validates
  the default export and optional hook signatures, and exits.
- Output is human-readable validation summary to stderr.
- Exit code 0 = script is loadable and well-formed.
- Exit code 1 = script load or validation failed.
- Exit code 2 = executor binary missing or failed to spawn.
- Policy, storage, proxy, adapter, and fan-out configuration are skipped entirely.

### Streaming Policy Flags

The `quarry run` command supports a `streaming` ingestion policy with configurable flush
triggers. At least one of `--flush-count` or `--flush-interval` must be
specified when `--policy=streaming`.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--flush-count` | int | | Flush after N events accumulate |
| `--flush-interval` | duration | | Flush every T duration (e.g. `5s`, `30s`) |

Semantics:
- Both may be specified. The first trigger to fire wins.
- Buffer is bounded internally. When the next event would exceed the
  bounds, ingestion flushes the buffered events itself and blocks until
  that flush completes. No count or interval trigger needs to fire: the
  flush counts as a `capacity` trigger (events are never dropped).
- On run termination, a final flush is always attempted (best effort).
- Flush trigger counts are surfaced in `stats metrics` (see [CONTRACT_METRICS.md](CONTRACT_METRICS.md)).

### Adapter Flags

The `quarry run` command supports optional event-bus adapter notification.
See [CONTRACT_INTEGRATION.md](CONTRACT_INTEGRATION.md) for semantics.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--adapter` | string | | Adapter type (`webhook`, `redis`) |
| `--adapter-url` | string | | Endpoint URL (required when `--adapter` set) |
| `--adapter-header` | string (repeatable) | | Custom header as `key=value` (webhook only) |
| `--adapter-channel` | string | | Pub/sub channel name (redis only, default `quarry:run_completed`) |
| `--adapter-timeout` | duration | `10s` | Per-request timeout |
| `--adapter-retries` | int | `3` | Retry attempts |
| `--adapter-publish-endpoint-path` | bool | `false` | Publish the path of `--storage-endpoint` in notifications |

Adapter invocation is best-effort. Failures are logged to stderr.
The run exit code is determined by execution outcome, never by adapter status.

### Event Sink Flags

The `quarry run` command supports optional event sink configuration for real-time
event delivery during a run. See [CONTRACT_INTEGRATION.md](CONTRACT_INTEGRATION.md) §Event Sink Model
for semantics.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--event-sink` | string (repeatable) | | Event sink type (`lode`, `redis`) |
| `--event-sink-lode-delivery` | string | `mandatory` | Delivery mode for Lode event sink |
| `--event-sink-redis-url` | string | | Redis URL (required when `--event-sink redis`) |
| `--event-sink-redis-stream-key` | string | `quarry:events` | Redis Streams key |
| `--event-sink-redis-max-len` | int | `100000` | Max stream length (-1 disables) |
| `--event-sink-redis-ttl` | duration | `24h` | Stream key TTL (a negative duration disables) |
| `--event-sink-redis-timeout` | duration | `2s` | Per-operation timeout |
| `--event-sink-redis-retries` | int | `2` | Retry attempts |
| `--event-sink-redis-delivery` | string | `mandatory` | Delivery mode for Redis event sink |

Semantics:
- `--event-sink` is repeatable. Each value adds a sink to the fan-out.
- When no `--event-sink` flags are set, events go to Lode only (backward
  compatible).
- Duplicate sink types are rejected.
- `--event-sink-redis-*` flags require `--event-sink redis`.
- Delivery modes: `mandatory` (failure may fail the run) or `best_effort`
  (failure logged, run continues).
- Config file: `events.sinks[]` array in YAML.
- Fan-out child runs inherit the parent's event sink configuration.

### Fan-Out Flags

The `quarry run` command supports optional derived work execution via enqueue events.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--max-duration` | duration | | Stop each run at this age and end it as `deadline_exceeded` ([CONTRACT_RUN.md](CONTRACT_RUN.md) §Run Deadline) |
| `--depth` | int | `0` | Max fan-out recursion depth (0 = disabled) |
| `--max-runs` | int | | Total child run cap (required when `--depth > 0`) |
| `--parallel` | int | `1` | Max concurrent child runs |

Semantics:
- `--depth 0` (default): enqueue events are advisory only, and no child run starts.
- `--depth > 0`: enqueue events trigger child runs up to the specified depth.
- `--max-runs` is mandatory when `--depth > 0` (safety rail).
- `--parallel > 1` without `--depth > 0` emits a stderr warning (no-op).
- Deduplication: identical `(target, params)` pairs are executed once.
- The root run determines the exit code (§Exit Codes), and child results do not affect it.
- Child run results appear in the fan-out summary printed to stdout.
- Child runs inherit the root run's `--source` and `--category` by default.
  Per-child overrides are supported via `emit.enqueue({ source, category })`.
- `target` is resolved as a file path relative to CWD (same as `--script`).
  Target resolution semantics may change. Do not depend on path resolution details.

**Caveats:**
- `storage.put()` in child scripts requires that storage is properly configured
  on the root run. A missing FileWriter will fail the child run immediately.
- Per-enqueue `source`/`category` overrides apply to the immediate child only.
  grandchildren inherit from their parent unless they also specify overrides.

### Config File

The `quarry run` command supports an optional `--config <path>` flag that loads a YAML
config file providing project-level defaults for run flags.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--config` | string | | Path to YAML config file |

**Precedence rules:**
1. CLI flags (explicitly set) always win.
2. Config file values are used if the CLI flag was not explicitly set.
3. urfave flag defaults apply if neither CLI nor config provides a value.

**Required field handling:**
- `--source`, `--storage-backend`, and `--storage-path` are not
  `Required` on the flag definition. They are validated after config merge.
  If missing from both CLI and config, an actionable error is returned.
- `--script` and `--run-id` remain `Required: true` (per-invocation, never
  in config).

**Proxy pool migration:**
- Proxy pools may be defined inline under `proxies:` in the config file,
  replacing the need for a separate `--proxy-config` JSON file.
- `--proxy-config` and config `proxies:` cannot both be present (config error).
- `--proxy-config` used alone still works but emits a deprecation warning.

**No auto-discovery:** Config files are loaded only via explicit `--config`.
There is no implicit `quarry.yaml` search in the working directory.

### Transparent Browser Reuse

By default, `quarry run` transparently reuses a Chromium browser process
across sequential invocations. The browser is launched as a detached process
on the first run and self-terminates after an idle timeout (default: 60s).

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--no-browser-reuse` | bool | `false` | Disable browser reuse (per-run browser) |
| `--no-browser` | bool | `false` | Run without a browser ([CONTRACT_RUN.md](CONTRACT_RUN.md) §Runs Without a Browser). The runtime acquires no browser server |

| Environment Variable | Default | Description |
|---------------------|---------|-------------|
| `QUARRY_BROWSER_ENDPOINT` | — | WebSocket URL of an externally managed browser (equivalent to `--browser-ws-endpoint`) |
| `QUARRY_BROWSER_IDLE_TIMEOUT` | `60` | Idle timeout in seconds before browser self-terminates |

**Semantics:**
- The browser server is a **transparent optimization**, analogous to
  `git credential-cache`. It self-terminates and requires no user management.
- `--browser-ws-endpoint` / `QUARRY_BROWSER_ENDPOINT` (explicit) takes
  absolute priority. Browser reuse is bypassed entirely when set.
- When an external endpoint is configured, the runtime performs a health
  check (`/json/version`) before launching the executor. If the browser is
  unreachable, the run fails with `OutcomeExecutorCrash` and a descriptive
  message.
- Fan-out (`--depth > 0`) uses the reusable browser if available and falls back
  to `LaunchManagedBrowser` when reuse is disabled. The managed browser routes
  its traffic through the run's resolved proxy and falls back to the run's
  `--resolve-from` to resolve puppeteer, as the reusable browser does.
- A run shares the reusable browser only when its launch settings match the
  server's. Before it asks for a lease, the runtime runs the executor's
  `--launch-identity` mode in the environment the server would get, which
  reports the browser that this run would launch: where each Puppeteer
  module resolves and its version, the Chrome file Puppeteer would start and
  its revision, the plugins, and Puppeteer's launch arguments before the
  plugins change them. The key digests that report, the executor's SHA-256,
  and the run's resolved proxy (never its password). A run whose key differs, or whose identity cannot be
  reported, launches its own browser (the reusable browser is not killed).
- The runtime and the server keep their state in the discovery directory,
  `$XDG_RUNTIME_DIR/quarry/browser-reuse/`, or
  `$TMPDIR/quarry-$UID/browser-reuse/` when `XDG_RUNTIME_DIR` is unset, as
  on macOS. Releases before v0.14.0 used the parent directory. Their
  servers and the current ones share no file, so neither reuses nor stops
  the other's, and each stops at its own idle timeout.
- The browser server writes its diagnostics to `browser-server.log` in the
  discovery directory, truncated at each launch. It never holds the output
  streams of the run that launched it, so that run's output ends when the
  run ends. The run's stderr names the log when it starts a server.
- Config file: `no_browser_reuse: true` in YAML.

**Server lifetime:**
- A run reaches the server through the Unix socket `server.sock` in the
  discovery directory. The run connects, sends the key of its launch
  settings (a SHA-256 of the settings above), and receives the browser's
  endpoint, or a refusal when the key differs from the server's. The run keeps the connection open
  until it ends.
- Each open connection is a reference to the server. The operating system
  closes a connection when its process ends, however the process ends, so
  the server's count of connections is exact. No file, PID, or timestamp
  stands for a run.
- The server shuts down once it has had no open connection for the idle
  timeout. It first stops listening, which removes `server.sock`, and then
  closes its browser. The server handles connections and its idle timer
  in one event loop, so it never shuts down while a connection is open.
- A run that finds no server, because `server.sock` is missing, refuses
  the connection, or closes it without a reply, takes an exclusive `flock`
  on `browser.lock`. Holding the lock, it connects again in case another
  run has started a server, and otherwise starts one and waits until it
  listens. The operating system releases the lock if its holder ends. A
  server that exits or fails to listen within 30 seconds is the only
  server the runtime stops, and the runtime stops it as its own child.
- A server records its browser's endpoint in `browser.json` as soon as it
  has launched the browser. A server that ends without closing its
  browser, as when it is killed with `SIGKILL`, leaves the browser running
  and recorded. The next server closes each recorded browser through the
  Chrome DevTools Protocol before it launches its own. A browser stays
  recorded, for a later server to close, until its port refuses
  connections or answers as anything but that browser. The endpoint carries
  the browser's own ID, so a record never names another browser. Only a
  server reads or writes `browser.json`, and only while it starts under
  the lock. A server that cannot read the record does not start, so it
  never replaces the record, and the run launches its own browser. A server killed while it launches its browser, before the
  endpoint exists, can leave that browser unrecorded.
- A server whose browser closes or crashes shuts down.
- When the runtime cannot tell whether a server is usable, the run does
  not share a browser. This holds when the connection fails for any other
  reason, the server does not reply within 5 seconds, or the browser it
  grants does not answer the health check (`/json/version`). In the last
  case the run releases its lease at once. The run launches
  its own browser, as on a launch mismatch, and its stderr gives the
  reason. No such failure stops a server or closes a browser.

**Reconciliation with "no background process" invariant:**
The invariant "No command starts a long-running background process" (§Invariants)
refers to user-visible daemons that require management (start/stop/monitor).
The reusable browser server is:
- Self-terminating (idle timeout)
- Not user-managed (no start/stop commands)
- Discoverable only via an ephemeral runtime socket
- Semantically equivalent to a kernel page cache or credential helper

This is a permitted side-effect, not a background service.

### Module Resolution

The `quarry run` command supports a `--resolve-from` flag for workspace and monorepo
setups where scripts import bare specifiers (`@myorg/db`, `shared-utils`)
that cannot be resolved from the script's directory.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--resolve-from` | string | | Path to `node_modules` directory for ESM resolution fallback |

| Environment Variable | Set by | Description |
|---------------------|--------|-------------|
| `QUARRY_RESOLVE_FROM` | Go runtime | Absolute path to the resolution fallback directory |

**Semantics:**
- The flag value must be an existing directory. It is absolutized at parse time.
- The Go runtime sets `QUARRY_RESOLVE_FROM` and prepends to `NODE_PATH` (CJS
  fallback) on the executor's environment.
- The Node executor registers an ESM resolve hook via `module.register()` in
  every mode, including validation and the shared browsers.
  The hook tries default resolution first, then falls back to
  `createRequire(resolveFrom)` for bare specifiers only.
- Relative and absolute specifiers are never intercepted by the hook.
- Config file: `resolve_from: /app/node_modules` in YAML.

**Why `NODE_PATH` alone is insufficient:**
`NODE_PATH` only affects CJS `require()`. ESM `import` ignores it entirely.
The `module.register()` hook is the correct mechanism for ESM (stable since
Node 20.6+).

---

## `init` (project setup)

Creates a script project in a directory: `quarry init [<directory>]`. The
directory defaults to the current one and is created when absent.

Files written:
- `package.json`: a private ES module package (`"type": "module"`). It
  depends on the SDK from JSR at a caret range of the CLI's version
  (`^X.Y.Z` for CLI X.Y.Z) and on `proxy-agent`. It depends on `puppeteer`,
  `puppeteer-extra`, and `puppeteer-extra-plugin-stealth` at the executor's
  peer ranges. Its `engines` field requires Node.js 22.18 or later, excluding 23.0
  through 23.5, and its
  `allowScripts` approves
  Puppeteer's install script, which downloads the browser
- `.npmrc`: the `@jsr` scope's registry, and `engine-strict=true`
- `mise.toml`: the CLI pinned to its own version
- `.gitignore`: `node_modules/` and the storage directory
- `links.ts`: an example script
- `quarry-data/`: the storage directory, created when absent

Rules:
- When any of those files already exists, `init` writes nothing and exits
  with status 1, naming the files. An existing storage directory is reused
- Each file is created exclusively, so `init` never replaces a file
- `init` installs nothing and starts no process. Its response lists the
  commands that install the project and run the example script
- `init` takes at most one directory
- The project requires Node.js 22.18 or later, excluding 23.0 through 23.5,
  where type stripping is on by default, and Puppeteer 25 requires 22.12. With `engine-strict`, `npm install`
  fails on an earlier Node.js before it installs anything

Response:
```
InitResponse:
  directory: string
  created: string[]   (the paths created, in order; a reused storage
                       directory is not listed)
  next: string[]      (the commands to run next, with the directory
                       quoted for a POSIX shell)
```

In table format, the paths written go to stderr and the next commands are
the rows.

---

## `inspect` (single-entity introspection)

The `inspect` commands return a deep view of a single entity and are read-only.
Data is sourced from the runtime’s read path (see [CONTRACT_LODE.md](CONTRACT_LODE.md)).

### `inspect run <run-id>`

Reads one run from storage. It never reports a run that storage does not
hold: a run that the selector and run ID do not locate exits 1 with
`run not found` on stderr. A start record whose dataset, source, category, day,
run ID, or partition differs from the selected key also exits 1, so the
response never describes a run copied under another key.

Required flags:
- `--storage-backend`, `--storage-path`
- `--source`, `--category`, `--day`: the dataset, these selectors, and the
  run ID form the keys for the run's start and end records. The command
  reads those keys directly, as on `list events`.

Optional flags:
- `--storage-dataset` and the S3 storage flags, as on `list runs`
- `--read-timeout=<duration>`, as on `list runs`

Response:
```
InspectRunResponse:
  run: Run                    # as on `list runs`
  policy: strict | buffered | streaming | null
  sidecar_files: SidecarFileSummary[] | null  # omitted when empty

SidecarFileSummary:
  filename: string
  content_type: string
  size: number
  path: string                # as the inventory records it; the stored key collapses consecutive slashes
```

The response reflects every committed snapshot of the run, whether or not its
partition index is complete ([CONTRACT_LODE.md](CONTRACT_LODE.md) §Run Contents).

The `policy` field comes from the metrics of the run's end record, or from its
latest visible metrics record, and is null without either. Metrics without a recognized policy
name makes the command exit 1 with an error on stderr.

The `sidecar_files` field lists files written via `storage.put()` during the
run and recorded in its end record or the visible snapshots' metadata
([CONTRACT_LODE.md](CONTRACT_LODE.md) § Sidecar File Inventory). The field is
omitted when the inventory is empty. A malformed inventory makes the command
exit 1 with an error on stderr that identifies the record or the snapshot.

---

## `stats` (aggregated facts)

The `stats` commands return aggregated, derived facts. They must not expose
internal counters from executors. Stats are derived from Lode.

### `stats metrics`

Returns the metrics of the run in storage that ended last: by `ended_at` of its
end record, or by `ts` of a metrics record of an earlier release. The command
reads each end record that matches its filters, so its cost grows with their number.
A record that it cannot read fails the command, because that run may be the latest.
It skips a metrics record that committed more than one hour before the latest end
it has read. A writer whose clock steps back further between a run's end and that
commit can hide the record.

Required flags:
- `--storage-backend=fs|s3`: storage backend for Lode reads
- `--storage-path=<path>`: storage path (fs: directory, s3: bucket/prefix)

Optional flags:
- `--storage-dataset=<name>`: Lode dataset ID (default: `"quarry"`)
- `--storage-region=<region>`: AWS region for S3 backend
- `--storage-endpoint=<url>`: custom S3 endpoint for S3-compatible providers, with the same meaning as on `run`
- `--storage-s3-path-style`: force path-style S3 addressing (required by many S3-compatible providers), with the same meaning as on `run`
- `--storage-attempt-timeout=<duration>`: the longest stall of an S3 request, default `60s`, with the same meaning as on `run`. Each read or write on the request's connection must make progress within it. Otherwise the attempt fails, and the SDK sends it again
- `--run-id=<id>`: read metrics for a specific run
- `--source=<source>`: filter by source partition
- `--read-timeout=<duration>`, as on `list runs`

Without both `--storage-backend` and `--storage-path`, the command exits 1
with an error on stderr (see Data Sources in [CONTRACT_METRICS.md](CONTRACT_METRICS.md)).

Response:
```
MetricsSnapshot:
  ts: time
  run_id: string
  job_id: string | null
  policy: string
  executor: string
  storage_backend: string
  runs_started_total: number
  runs_completed_total: number
  runs_failed_total: number
  runs_crashed_total: number
  events_received_total: number
  events_persisted_total: number
  events_dropped_total: number
  dropped_by_type: map[string]number (optional)
  executor_launch_success_total: number
  executor_launch_failure_total: number
  executor_crash_total: number
  ipc_decode_errors_total: number
  lode_write_success_total: number
  lode_write_failure_total: number
  lode_write_retry_total: number
  artifact_index_write_failure_total: number
  flush_triggers: map[string]number (optional, streaming policy only)
```

Metric names match [CONTRACT_METRICS.md](CONTRACT_METRICS.md). See [CONTRACT_METRICS.md](CONTRACT_METRICS.md) for the
outcome-to-metric mapping (which outcomes increment which counters).
Dimensions are included for traceability.

Usage examples:
```
quarry stats metrics --storage-backend fs --storage-path /data/quarry
quarry stats metrics --storage-backend fs --storage-path /data/quarry --run-id run-001
quarry stats metrics --storage-backend s3 --storage-path mybucket/quarry --storage-region us-west-2
quarry stats metrics --storage-backend s3 --storage-path mybucket/quarry --storage-endpoint https://s3.example.com --storage-s3-path-style
quarry stats metrics --storage-backend fs --storage-path /data/quarry --format json
```

---

## `list` (enumeration)

The `list` commands return thin slices (not inspect-level detail).

### `list runs`

Runs are listed from their run records ([CONTRACT_RUN.md](CONTRACT_RUN.md) §Run Records,
§Reading Run Records). Without both `--storage-backend` and `--storage-path`,
the command exits 1 with an error on stderr.

Flags:
- `--storage-backend`, `--storage-path`: required
- Storage flags as on `stats metrics` (`--storage-dataset`, `--storage-region`,
  `--storage-endpoint`, `--storage-s3-path-style`)
- `--source`, `--category`, `--day`: leading selectors, in that order
  ([CONTRACT_LODE.md](CONTRACT_LODE.md) §Run Record Namespace). `--category` requires
  `--source`, and `--day` requires `--category`. Omitting all three lists
  the whole dataset
- `--read-timeout=<duration>`: the bound on the whole read of storage
  (default `5m`). A listing that reads many objects, such as the events of
  a run that wrote each event as its own segment, may need more.
- `--state=succeeded|failed|unterminated`
- `--limit=<n>` (0 = no limit)
- `--after=<cursor>`: the `next` value of a previous page

Response (`json`, `yaml`):
```
RunPage:
  runs: Run[]
  next: string        # omitted on the last page

Run:
  run_id: string
  job_id: string          # omitted when unknown
  parent_run_id: string   # omitted when absent
  attempt: number
  dataset: string
  source: string
  category: string
  day: string             # YYYY-MM-DD
  partition: string       # Hive-encoded partition prefix
  started_at: time | null # null when backfilled
  deadline_at: time       # omitted when the run declares no max duration
  state: succeeded | failed | unterminated  # backfilled: from the terminal event
  backfilled: bool        # records written by index rebuild
  ended_at: time | null   # null when unterminated
  outcome: string | null  # CONTRACT_RUN.md outcome; null when unterminated or backfilled
  terminal: string | null # run_complete | run_error | null
  message: string         # omitted when absent
  event_count: number | null # null when unterminated or backfilled
```

The `table` format renders `runs` only and prints `More runs: --after <cursor>` to
stderr when another page exists.

Ordering and paging: runs are ordered by record key (source, category,
day, run ID) on every backend. `next` is the key of the last run returned.
Passing it as `--after` returns the runs after it. `next` is present only
when another run matching the request exists. The cursor is a key
position, not a reference to a stored run. Listing resumes at the first
start-record key after it, so paging stays correct when the run it names
is deleted between pages (for example, by retention). A value that does
not have the shape of a start-record key under the selected prefix, with
each key component encoded exactly as the write path encodes it, is an
error. A well-formed key that names no run is accepted, and listing
resumes after its position. With `--state`, a page holds up to `--limit`
matching runs.

Selector values are rejected when they are `.`, `..`, or contain a `.` or
`..` path segment ([CONTRACT_LODE.md](CONTRACT_LODE.md) §Key Encoding): stores normalize such
segments, which would widen the prefix beyond the selected runs.


### `list events`

Lists one run's events, read from storage.

Required flags:
- `--storage-backend`, `--storage-path` (and the other storage flags as on
  `list runs`)
- `--source`, `--category`, `--day`, `--run-id`: these locate the run's
  records directly

Optional flags:
- `--read-timeout=<duration>`, as on `list runs`

Response (`json`, `yaml`):
```
RunEvents:
  run: Run             # as in list runs
  events: object[]     # stored event records, in seq order
```

The `events` field holds the run's stored records of `record_kind` `event` and
`artifact_event` ([CONTRACT_LODE.md](CONTRACT_LODE.md) §Record Types), ordered by `seq`.
The metrics record, and the artifact chunk records of a run that a release before 0.15 wrote, are not events and are omitted.
Item payloads are returned as stored. Quarry does not know a script's
item schema. The run's partitions are addressed from its start record's
`partition`, and every committed snapshot under it is read
([CONTRACT_LODE.md](CONTRACT_LODE.md) §Run Contents). `table` renders one summary row per record (`seq`, `type`,
`record_kind`, `ts`, `event_id`), and `json` and `yaml` carry the full records.

A run with no start record is an error (`run not found`).

### `list artifacts`

Lists one run's artifacts, read from storage. It takes the same flags as
`list events`, and `--run-id` is required.

Response (`json`, `yaml`):
```
RunArtifacts:
  run: Run               # as in list runs
  artifacts: Artifact[]  # in seq order, one per artifact ID

Artifact:
  artifact_id: string
  name: string
  content_type: string
  size_bytes: number
  seq: number                 # the seq of its commit record
  storage: volume | empty | chunks
  volume_snapshot_id: string  # omitted unless storage is volume
  sha256: string              # omitted for a run that a release before 0.15 wrote
```

Each artifact is described by its commit record ([CONTRACT_LODE.md](CONTRACT_LODE.md)
§Commit Record Schema), so an artifact whose event never arrived is not
listed. `storage` names where the bytes are: a Lode Volume, no bytes at
all, or the chunk records of a run that a release before 0.15 wrote. For
a run with Volumes, the command reads commit records and no artifact
bytes. A run that a release before 0.15 wrote keeps its commit records in
the partition of its chunk records, so the command reads both.
`table` renders `artifacts` only.

A run with no start record is an error (`run not found`).

---

## `read` (bytes)

The `read` commands write stored bytes, not a rendered listing, so they
take no `--format` or `--no-color`.

### `read artifact`

Writes one artifact's bytes, read from storage, from the place its
commit record names (§list artifacts).

Required flags:
- `--storage-backend`, `--storage-path` (and the other storage flags as on
  `list runs`)
- `--source`, `--category`, `--day`, `--run-id`: these locate the run's
  records directly
- `--artifact-id`: the artifact, as `list artifacts` names it

Optional flags:
- `--out=<path>`: the file to write. The command creates it and refuses a
  path that exists. Without `--out` the bytes go to stdout, and a stdout
  that is a terminal is an error.
- `--offset=<n>` and `--length=<n>`: the range to write, in bytes. The
  range starts at `--offset` (0 when not given) and runs to the end of the
  artifact when `--length` is not given. A range that does not lie
  inside the artifact is an error, and nothing is written.

Verification:
- A read of the whole artifact computes the SHA-256 of the bytes it
  writes and compares it with the digest in the commit record. A mismatch
  exits non-zero. A run that a release before 0.15 wrote records no
  digest, so its whole reads are not compared.
- A range read is not compared with any digest, because the commit record
  states the digest of the whole artifact only.
- Bytes reach stdout as they are read, so a caller MUST treat what it
  received as unverified until the command exits zero. With `--out`, a
  failed read removes the file it created.

Exit codes: 0 when every requested byte was written and, for a whole read,
the digest matched. Any other outcome exits 1 with the reason on stderr.

The command reads the artifact's commit index entry, which names the
snapshot that holds the commit record ([CONTRACT_LODE.md](CONTRACT_LODE.md) §Commit Index). The
number of store requests therefore stays the same however many artifacts
the run holds. When the
run has no entry for the artifact, the command finds the record by
reading the run's artifact partition. The number of store requests in a partition read
grows with the number of the dataset's snapshots. The command therefore writes the reason for
each partition read to stderr. For an artifact stored in a Volume, the command reads the
Volume's snapshot one range at a time. A run from a release before 0.15 stores each
artifact as chunk records. The command reads those records together with
the rest of the artifact partition and assembles the artifact from them.

A run with no start record is an error (`run not found`), and so is an
artifact ID that no commit record names (`artifact not found`).

---

## `index` (run records)

### `index rebuild`

Backfills run records for runs written before v0.14.0, which `list runs`
cannot otherwise find ([CONTRACT_RUN.md](CONTRACT_RUN.md) §Backfilled Run Records). It scans
the dataset's committed snapshots and writes a start record for each run that
has no start record. An end record follows when the stored data shows that
the run ended, and the command reports what it wrote. Records are created, never
replaced, so a rerun writes only the records still missing, and rerunning
an interrupted rebuild resumes it.

Flags:
- `--storage-backend`, `--storage-path` (required) and the other storage
  flags as on `list runs`
- `--dry-run`: report what would be written, without writing it
- `--format`, `--no-color`

Response (`json`, `yaml`):
```
RebuildReport:
  dataset: string
  dry_run: bool
  runs_scanned: number
  already_indexed: number   # runs that already have records; not listed in runs
  starts_written: number    # in a dry run: would be written
  ends_written: number
  skipped: number
  runs: RebuiltRun[]

RebuiltRun:
  source: string
  category: string
  day: string
  run_id: string
  partition: string
  wrote_start: bool
  wrote_end: bool
  no_end: string    # why no end record was written; omitted otherwise
  skipped: string   # why the run was not indexed; omitted otherwise
```

The `table` format renders `runs` and prints the totals to stderr. A store error
terminates the rebuild with exit code 1 after the partial report is
rendered.

---

## `prune` (run retention)

Removes whole runs, chosen by state and age, as [CONTRACT_LODE.md](CONTRACT_LODE.md) §Run
Retention defines: the run's snapshots, sidecar files, artifact Volumes,
and run records.

Flags:
- `--storage-backend`, `--storage-path` (required) and the other storage
  flags as on `list runs`
- `--source`, `--category`, `--day`: leading selectors, as on `list runs`
- `--run-id`: prune only this run, which requires `--source`, `--category`, and
  `--day`. A run that no longer exists is not an error
- `--succeeded-days=<n>`, `--failed-days=<n>`: prune runs in that state
  whose end record is at least `n` days old. `0` prunes every such run
- `--unterminated-days=<n>`: prune unterminated runs that started, and
  last wrote, at least `n` days ago. `n` must be at least 1 and should
  exceed the longest run
- A day count must lie between 0 and the largest count a duration holds
  (106751). Any other value is an error
- `--sweep-grace=<duration>`: after the runs, sweep the whole dataset,
  reclaiming data of writes that never committed once it is older than the
  duration. `0` (the default) skips the sweep
- `--dry-run`: report what would be removed, without removing anything
- `--progress`: while the prune runs, write one line to stderr per phase
  start (`started`), run-count update (`progress`), and phase completion
  (`finished`). When a prune whose options were accepted returns, a last
  line gives its outcome (`completed`, `failed`, or `canceled`); options
  refused before the prune reads storage print the error and no progress
  line. A signal that ends the process
  ends the output without that line, as it ends the command without a
  report. Each line holds the phase (`discovery`, `runs`, `end-records`,
  `sweep`), the run counts, and the elapsed time, never a run key or an
  error message. The examined total is `?` until the discovery returns. In
  a dry run the counts say "would prune". "Missing when read" counts runs
  whose start record was absent when read: a run removed since the listing,
  or a `--run-id` that was never stored. Run counts update when about a
  hundredth of the runs has been examined, or after a run once a second has
  passed. Without the flag stderr is unchanged, and the flag changes neither
  stdout nor any decision
- `--format`, `--no-color`

At least one age flag is required. The prune keeps every run in a state whose flag is not set.
A selector or `--run-id` given with an empty value is an error, because
an empty selector would widen the prune instead of narrowing it.

Response (`json`, `yaml`):
```
PruneReport:
  dataset: string
  dry_run: bool
  runs_scanned: number
  not_due: number          # runs the ages do not select; not listed in runs
  runs_pruned: number      # in a dry run: would be pruned
  runs_kept: number        # selected, but kept for the reason in kept
  snapshots: number
  objects: number
  bytes: number
  sidecar_objects: number
  volumes: number          # artifact Volumes removed
  index_entries: number    # commit index entries deleted
  runs: PrunedRun[]
  orphan_end_records: number # end records without a start record; deleted
  unparseable: string[]    # malformed start-record keys; omitted when none
  sweep: SweepReport       # omitted when no sweep ran

PrunedRun:
  source: string
  category: string
  day: string
  run_id: string
  partition: string
  state: succeeded | failed | unterminated
  since: time              # the instant the age is measured from
  pruned: bool
  snapshots: number
  objects: number
  bytes: number
  sidecar_objects: number  # sidecar files and their .meta.json companions
  volumes: number          # artifact Volumes removed
  index_entries: number    # commit index entries deleted
  kept: string             # why a selected run was kept; omitted otherwise
  skipped: string[]        # recorded sidecar paths left in place; omitted when none

SweepReport:
  settled: number
  objects: number
  bytes: number
  unsized: number
  orphans: number
  volumes: number          # artifact Volumes of runs without a start record, removed
  index_entries: number    # commit index entries of runs without a start record, deleted
  unparseable: string[]    # omitted when none
```

The prune keeps the run that holds the dataset's head (`kept` gives the
reason), and a later prune removes it once another run commits. `table` renders
`runs` and prints the totals to stderr. A store error terminates the prune
with exit code 1 after the partial report is rendered. A rerun resumes it.

---

## `debug` (sharp tools, opt-in)

The `debug` commands are opt-in diagnostic tools and **must not execute work**.
They are read-only: they start no run and change no runtime state, dataset,
run, or policy.

### `debug resolve proxy <pool>`

Purpose:
- test selector logic
- validate configuration
- reason about rotation

Response:
```
ResolveProxyResponse:
  endpoint: ProxyEndpoint
```

The `table` format shows the endpoint's fields. The command takes exactly one
pool name and exits 1 on any further argument.

This command is read-only. It peeks at the selection that the pool's strategy
would make and never advances rotation state, writes to Lode, or affects runs
or policies.

---

## `version`

The `version` command reports the canonical project version.
It must not contact the executor.

Response:
```
VersionResponse:
  version: string
  commit: string
```

### Lockstep Versioning

All Quarry components share a single canonical version defined in `types.Version`.
This includes:
- CLI version
- Emit contract version ([CONTRACT_EMIT.md](CONTRACT_EMIT.md))
- IPC contract version ([CONTRACT_IPC.md](CONTRACT_IPC.md))

Version changes require updating the single source constant. There is no separate
"contract version": the project version is the contract version.
