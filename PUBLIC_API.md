# Quarry Public API

Quarry runs Puppeteer scripts written against its SDK. This guide covers
installing Quarry, writing and running a script, the emit API and the CLI,
the experimental surface, and the known limitations of this release. The
contracts under [`docs/contracts/`](docs/contracts/) state the rules.

---

## Prerequisites

| Tool | Version | Source |
|------|---------|--------|
| Go | 1.27.0 or later (CI and the container build with 1.27.3) | [`quarry/go.mod`](quarry/go.mod), [`mise.toml`](mise.toml) |
| Node.js | 22.18+ (22.6+ with a flag) | Native TS support (see note) |
| pnpm | 10.28.2 | `package.json#packageManager` |

**Node.js version note:** Quarry scripts are TypeScript and use Node's native
type stripping. Node 22.18 and later 22.x releases, and Node 23.6 and later,
enable it by default. Releases 22.6 through 22.17 and 23.0 through 23.5
require the `--experimental-strip-types` flag, set through `NODE_OPTIONS`. The SDK and
executor accept puppeteer `^24 || ^25`. Puppeteer 25 requires Node 22.12+,
so on Node 22.6–22.11 stay on puppeteer 24. With puppeteer 25, browser
downloads honor `HTTP_PROXY`/`HTTPS_PROXY` only if `proxy-agent` is
installed alongside it (it became an optional peer dependency).

Quarry is **TypeScript-first** and **ESM-only**.

---

## Installation

### Via mise (recommended)

Run `mise use` in your script project. It installs the CLI, pins the version
in the project's `mise.toml`, and, with mise's shell activation
(`mise activate`) configured, puts `quarry` on your `PATH` there:

```bash
mise use github:pithecene/quarry@0.22.0
```

The resulting `mise.toml` entry:

```toml
[tools]
"github:pithecene/quarry" = "0.22.0"
```

### Via Docker

```bash
# Full image: includes Chrome for Testing and fonts (amd64 only, recommended)
docker pull ghcr.io/pithecene/quarry:0.22.0

# Slim image: no browser, multi-arch (bring your own Chromium through --browser-ws-endpoint)
docker pull ghcr.io/pithecene/quarry:0.22.0-slim
```
See the [container guide](docs/guides/container.md) for `docker run` and Docker Compose examples.

### SDK

The `quarry init` command creates a new project with everything below
(the [CLI guide](docs/guides/cli.md) § `init`). These steps set up a project
by hand or add Quarry to an existing one.

Scripts run as ES modules, and the executor loads Puppeteer, `puppeteer-extra`,
and the stealth plugin from the script's project. A project that sets
`QUARRY_STEALTH=0` and enables no other plugin needs Puppeteer alone. Create the project and
install the SDK with those packages. On Node 22.6 through 22.11, install
`puppeteer@24` in place of `puppeteer` in either command below. Both commands
install `proxy-agent` before the SDK, which brings in Puppeteer, so that Puppeteer's browser download
honors `HTTP_PROXY` and `HTTPS_PROXY` when a proxy is configured.

```bash
npm init -y
npm pkg set type=module
npm install proxy-agent
npx jsr add @pithecene/quarry-sdk
npm install puppeteer puppeteer-extra puppeteer-extra-plugin-stealth
```

Or install from GitHub Packages with pnpm. GitHub Packages serves the
`@pithecene` scope from its own registry and requires a GitHub token with the
`read:packages` scope. The `.npmrc` lines below read that token from the
`GITHUB_TOKEN` environment variable:

```bash
npm init -y
npm pkg set type=module
echo "@pithecene:registry=https://npm.pkg.github.com" >> .npmrc
echo '//npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}' >> .npmrc
pnpm add proxy-agent
pnpm add @pithecene/quarry-sdk puppeteer puppeteer-extra puppeteer-extra-plugin-stealth
```

### From source

```bash
git clone https://github.com/pithecene/quarry.git
cd quarry
pnpm install
task build
```

---

## Quick Start

### 1. Clone and Build

```bash
git clone https://github.com/pithecene/quarry.git
cd quarry
pnpm install
task build
```

### 2. Run an Example

A source build runs the workspace executor, which resolves the Puppeteer
packages from the workspace's `executor-node/` package:

```bash
mkdir -p ./quarry-data

./quarry/quarry run \
  --executor ./executor-node/dist/bin/executor.js \
  --script ./examples/demo.ts \
  --run-id my-first-run \
  --source demo \
  --storage-backend fs \
  --storage-path ./quarry-data
```

Expected output:
```
run_id=my-first-run, attempt=1, outcome=success, duration=...
```

---

## Script Authoring

### Export Shape

Scripts **must** export a default async function:

```typescript
import type { QuarryContext } from "@pithecene/quarry-sdk";

export default async function run(ctx: QuarryContext): Promise<void> {
  // Your extraction logic here
}
```

This is the **only** supported entry point shape.

### Lifecycle Hooks

Scripts may export **optional lifecycle hooks** alongside the default function.
All hooks are optional. A script that exports none runs as it would without hooks.

```typescript
import type { QuarryContext, PrepareResult, TerminalSignal, RunMeta } from "@pithecene/quarry-sdk";

// Runs before browser launch. Can skip or transform the job.
export function prepare(job: unknown, run: RunMeta): PrepareResult {
  if (isStale(job)) return { action: "skip", reason: "stale job" };
  return { action: "continue", job: enrichJob(job) };
}

// Runs before the main script function
export async function beforeRun(ctx: QuarryContext): Promise<void> { }

// Main script (required)
export default async function run(ctx: QuarryContext): Promise<void> { }

// Runs after script completes successfully (not called on error)
export async function afterRun(ctx: QuarryContext): Promise<void> { }

// Runs when the script throws (not called after manual terminal emit)
export async function onError(error: unknown, ctx: QuarryContext): Promise<void> { }

// Runs after script execution, before terminal event. Emit is still open.
export async function beforeTerminal(signal: TerminalSignal, ctx: QuarryContext): Promise<void> { }

// Runs after terminal emission attempt. Context exists but emit throws.
export async function cleanup(ctx: QuarryContext): Promise<void> { }
```

**Execution order:**

```mermaid
flowchart TD
  load[Load script] --> prepare{{prepare}}
  prepare -- skip --> skipped["Emit run_complete({skipped})"] --> skipResult[run_result] --> skipReturn([Return])
  prepare -- "continue, optionally with a transformed job" --> browser[Acquire browser] --> context[Create context]
  context --> beforeRun{{beforeRun}} --> script["script()"]
  script -- success --> afterRun{{afterRun}}
  script -- error --> onError{{onError}}
  afterRun --> beforeTerminal{{"beforeTerminal<br/>emit still open, terminal not yet written"}}
  onError --> beforeTerminal
  beforeTerminal --> terminal[Auto-emit terminal] --> cleanup{{cleanup}} --> result[run_result] --> done([Return])
```

Hexagons are the script's hooks, and rectangles are the runtime's own steps.

**Hook rules:**

| Hook | When it runs | Receives | Error handling |
|------|-------------|----------|----------------|
| `prepare` | Before browser launch | `(job, run)` | Throw → crash (no browser launched) |
| `beforeRun` | Before script | `(ctx)` | Throw → enters error path |
| `afterRun` | After script success | `(ctx)` | Throw → enters error path |
| `onError` | After script error | `(error, ctx)` | Swallowed |
| `beforeTerminal` | Before terminal emit | `(signal, ctx)` | Swallowed |
| `cleanup` | After terminal attempt | `(ctx)` | Swallowed |

**Return values of `prepare`:**

| Return | Behavior |
|--------|----------|
| `{ action: "continue" }` | Proceed with original job |
| `{ action: "continue", job }` | Proceed with transformed job |
| `{ action: "skip" }` | Skip run — emit `run_complete({skipped: true})` |
| `{ action: "skip", reason }` | Skip run — emit `run_complete({skipped: true, reason})` |

> **Note:** When `prepare` returns `skip`, **no other hooks run**. There is no
> browser, no context, and no cleanup. The run completes immediately.

### Context Object

The `QuarryContext` provides:

| Property | Type | Description |
|----------|------|-------------|
| `job` | `unknown` | Job payload (from `--job` or `--job-json`) |
| `run` | `RunMeta` | Run metadata (run_id, attempt, job_id, etc.) |
| `page` | `Page` | Puppeteer page instance |
| `browser` | `Browser` | Puppeteer browser instance |
| `browserContext` | `BrowserContext` | Puppeteer browser context |
| `emit` | `EmitAPI` | Output emission interface |
| `storage` | `StorageAPI` | Sidecar file upload interface |
| `memory` | `MemoryAPI` | Memory pressure monitoring |

### Terminal Behavior

A script terminates in one of these ways:

1. **Normal return**: Executor emits `run_complete` automatically
2. **Throw error**: Executor emits `run_error` automatically
3. **Explicit `emit.runComplete()`**: Script signals success
4. **Explicit `emit.runError()`**: Script signals failure

After a terminal event, further emit calls are undefined behavior.

---

## Emit API

The `emit.*` API is the **primary output mechanism** for scripts. For sidecar
file uploads, see the Storage API below. The artifact byte path is
experimental (§Experimental Surface).

### Primary Methods

```typescript
// Emit structured data (primary output)
await ctx.emit.item({
  item_type: "product",
  data: { name: "Widget", price: 9.99 }
});

// Emit binary artifact (screenshot, PDF, etc.)
const artifactId = await ctx.emit.artifact({
  name: "screenshot.png",
  content_type: "image/png",
  data: buffer  // Buffer or Uint8Array
});

// Emit an artifact too large to hold whole, one range at a time
const writer = await ctx.emit.artifactWriter({
  name: "export.zip",
  content_type: "application/zip",
  size_bytes: 595_847_268,
  sha256: "1ded…"  // optional: the runtime refuses a mismatch
});
await writer.writeAt(0, firstRange);  // ranges in any order, none overlapping
await writer.writeAt(8_388_608, secondRange);
const zipId = await writer.commit();  // once the ranges cover size_bytes

// Retain an HTTP object of up to 1 GiB as one artifact, in Range chunks
// (import { retainHttpObject } from "@pithecene/quarry-sdk")
const retained = await retainHttpObject(ctx, "https://example.com/day.zip", {
  name: "day.zip"
});  // retained.artifact_id, retained.sha256, retained.chunks

// Emit progress checkpoint
await ctx.emit.checkpoint({
  checkpoint_id: "page-2",
  note: "Completed page 2 of 10"
});
```

### Logging

```typescript
await ctx.emit.debug("Debug message", { field: "value" });
await ctx.emit.info("Info message");
await ctx.emit.warn("Warning message");
await ctx.emit.error("Error message");
```

### Advisory Methods (Not Guaranteed)

```typescript
// Suggest enqueueing additional work
await ctx.emit.enqueue({
  target: "detail-page",
  params: { url: "https://example.com/item/123" },
  // Optional partition overrides (default: inherit from root run)
  // source: "other-source",
  // category: "other-category",
});

// Suggest proxy rotation
await ctx.emit.rotateProxy({ reason: "rate limited" });
```

### Batching Enqueue Calls

For high fan-out workloads that discover hundreds or thousands of items,
`createBatcher` groups items into fewer, larger enqueue events, which reduces
child run count and scheduling overhead.

```typescript
import { createBatcher } from "@pithecene/quarry-sdk";

export default async function run(ctx: QuarryContext): Promise<void> {
  const batcher = createBatcher(ctx.emit, {
    size: 50,          // items per batch
    target: "detail.ts",
  });

  for (const url of discoveredUrls) {
    await batcher.add({ url });  // auto-flushes every 50 items
  }
  await batcher.flush();          // emit any remaining items
}
```

- `size` must be a positive integer (throws `RangeError` otherwise)
- Each flush emits a single `enqueue` event with `params: { items: T[] }`
- Call `flush()` before `runComplete()`: the batcher discards items buffered after a terminal event
- Optional `source` and `category` in options override partition keys for all batched enqueue events

### Storage API

The `storage.put()` method writes sidecar files directly to addressable storage paths,
bypassing the event pipeline. It is experimental (§Experimental Surface).

```typescript
// Write a file to storage (e.g., images, CSVs, raw HTML)
const result = await ctx.storage.put({
  filename: "product-image.png",
  content_type: "image/png",
  data: buffer  // Buffer or Uint8Array
});

// result.key is the resolved Hive-partitioned storage path
// e.g. "datasets/quarry/partitions/source=my-source/category=default/day=2026-02-23/run_id=run-001/files/product-image.png"
console.log(result.key);

// Include the storage key in emitted items for downstream correlation
await ctx.emit.item({
  item_type: "product",
  data: { name: "Example", image_key: result.key }
});
```

Rules:
- Filename must be flat (no `/`, `\`, or `..`)
- Maximum file size: 8 MiB
- Shares ordering and fail-fast with `emit.*`
- Cannot be called after a terminal event (`run_complete` / `run_error`)
- Returns `StoragePutResult` with the resolved `key`
- Promise rejects on backend write failure: errors are recoverable

Files land at Hive-partitioned paths under the storage root:
```
<storage-path>/datasets/<dataset>/partitions/source=<s>/category=<c>/day=<d>/run_id=<r>/files/<filename>
```

#### Sidecar File Inventory

Files written via `storage.put()` are automatically tracked in Lode snapshot
`Metadata` under the `sidecar_files` key. Downstream consumers can enumerate
files for a run via `snapshot.Manifest.Metadata["sidecar_files"]` instead of
prefix-scanning storage.

Each entry includes `path`, `filename`, `content_type`, and `size`. File refs
are flushed into the snapshot on event writes. The end record of a run names every file the run wrote. For a run
whose end record names none, union `sidecar_files` from all snapshots for that
`run_id`.

See the [storage contract](docs/contracts/CONTRACT_LODE.md) § Sidecar File Inventory for the
normative specification.

### Batching File Uploads

For workloads that write many files, `createStorageBatcher` dispatches
multiple `storage.put()` calls with bounded concurrency, which eliminates
user-code latency between puts without creating unbounded promise counts.

```typescript
import { createStorageBatcher } from "@pithecene/quarry-sdk";

export default async function run(ctx: QuarryContext): Promise<void> {
  const batch = createStorageBatcher(ctx.storage, { concurrency: 16 });

  for (const img of images) {
    batch.add({
      filename: img.name,
      content_type: "image/png",
      data: img.buffer,
    });
  }
  await batch.flush();  // wait for all writes before terminal event
}
```

- `concurrency` defaults to 16 (must be a positive integer)
- Call `flush()` before terminal events, or the batcher discards the buffered writes
- Fail-fast: first error rejects all queued writes and poisons the batcher
- Reusable after a successful `flush()`

### Memory Pressure API

The `ctx.memory` API provides pull-based memory monitoring for container-constrained
workloads. Reports node heap, browser heap, and cgroup usage with pressure
classification.

```typescript
export default async function run(ctx: QuarryContext): Promise<void> {
  // Check memory pressure before heavy operations
  if (await ctx.memory.isAbove("high")) {
    await ctx.emit.warn("Memory pressure is high, reducing batch size");
  }

  // Full snapshot with all sources
  const snap = await ctx.memory.snapshot();
  console.log(snap.node.ratio);     // 0.0–1.0
  console.log(snap.cgroup?.ratio);   // null if not in container
  console.log(snap.pressure);        // 'low' | 'moderate' | 'high' | 'critical'

  // Opt out of browser metrics (avoids CDP call)
  const nodeOnly = await ctx.memory.snapshot({ browser: false });
}
```

Pressure levels (default thresholds):

| Ratio | Level |
|-------|-------|
| < 0.5 | `low` |
| 0.5–0.7 | `moderate` |
| 0.7–0.9 | `high` |
| ≥ 0.9 | `critical` |

---

## CLI Reference

### Run Command

```bash
quarry run [options]
```

**Config file:**

| Flag | Description |
|------|-------------|
| `--config <path>` | Path to YAML config file with project-level defaults (see the [configuration reference](docs/guides/configuration.md)) |

CLI flags always override config file values.

**Required flags:**

| Flag | Description |
|------|-------------|
| `--script <path>` | Path to TypeScript script |
| `--run-id <id>` | Unique run identifier |
| `--source <name>` | Source identifier for partitioning |
| `--storage-backend <fs\|s3>` | Storage backend |
| `--storage-path <path>` | Storage location |

> **Note:** `--source`, `--storage-backend`, and `--storage-path` can also
> be provided via `--config` file. They are required at runtime but do not
> need to appear on the CLI if set in the config.

**Optional flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--attempt <n>` | 1 | Attempt number |
| `--job <json>` | `{}` | Job payload as inline JSON object |
| `--job-json <path>` | | Path to JSON file containing job payload (must be object) |
| `--category <name>` | `default` | Category for partitioning |
| `--policy <strict\|buffered\|streaming>` | `strict` | Ingestion policy |
| `--flush-count <n>` | | Flush after N events (streaming policy) |
| `--flush-interval <duration>` | | Flush every interval, e.g. `5s` (streaming policy) |
| `--report <path>` | | Write structured JSON report to path on exit (use `-` for stderr) |
| `--quiet` | `false` | Suppress non-error output |

> **Note:** `--job` and `--job-json` are mutually exclusive. Using both is an error.
> The payload **must** be a top-level JSON object. Arrays, primitives, and null are rejected.

> **Streaming policy:** At least one of `--flush-count` or `--flush-interval` must be specified
> when `--policy=streaming`. Both may be specified. The first trigger to fire wins.
> See the [policy guide](docs/guides/policy.md) for details.

**Adapter flags (event-bus notification):**

| Flag | Default | Description |
|------|---------|-------------|
| `--adapter <type>` | | Adapter type (`webhook`, `redis`) |
| `--adapter-url <url>` | | Endpoint URL (required when `--adapter` set) |
| `--adapter-header <key=value>` | | Custom HTTP header (repeatable, webhook only) |
| `--adapter-channel <name>` | `quarry:run_completed` | Pub/sub channel name (redis only) |
| `--adapter-timeout <duration>` | `10s` | Notification timeout |
| `--adapter-retries <n>` | `3` | Retry attempts |
| `--adapter-publish-endpoint-path` | `false` | Publish the path of `--storage-endpoint` in notifications |

**Event sink flags (real-time event delivery):**

| Flag | Default | Description |
|------|---------|-------------|
| `--event-sink <type>` | | Event sink type (`lode`, `redis`), repeatable |
| `--event-sink-lode-delivery` | `mandatory` | Delivery mode for Lode event sink |
| `--event-sink-redis-url <url>` | | Redis URL (required when `--event-sink` includes `redis`) |
| `--event-sink-redis-stream-key` | `quarry:events` | Redis Streams key |
| `--event-sink-redis-max-len` | `100000` | Max stream length (-1 disables) |
| `--event-sink-redis-ttl` | `24h` | Stream key expiry (`-1s` disables) |
| `--event-sink-redis-timeout` | `2s` | Per-operation timeout |
| `--event-sink-redis-retries` | `2` | Retry attempts |
| `--event-sink-redis-delivery` | `mandatory` | Delivery mode for Redis event sink |

> **Event sinks vs adapters:** Event sinks deliver events in real time during a
> run. Adapters fire once after a run completes. Both can be used together.
> When no `--event-sink` flags are set, events go to Lode only (default).
> See the [integration contract](docs/contracts/CONTRACT_INTEGRATION.md) and the [integration guide](docs/guides/integration.md).

**Fan-out flags (derived work execution):**

| Flag | Default | Description |
|------|---------|-------------|
| `--depth <n>` | `0` | Maximum recursion depth (0 = disabled) |
| `--max-runs <n>` | | Total child run cap (required when `--depth > 0`) |
| `--parallel <n>` | `1` | Maximum concurrent child runs |

**Browser reuse:**

| Flag | Env Var | Description |
|------|---------|-------------|
| `--browser-ws-endpoint <url>` | `QUARRY_BROWSER_ENDPOINT` | Connect to an externally managed browser via WebSocket URL (skips the per-run Chromium launch, as the [CLI guide](docs/guides/cli.md) describes) |
| `--no-browser-reuse` | — | Disable transparent browser reuse across runs (forces per-run Chromium launch) |
| `--no-browser` | — | Run without a browser: the executor launches none and never loads Puppeteer, and `ctx.page`, `ctx.browser` and `ctx.browserContext` throw `NoBrowserError` |

By default, Quarry transparently reuses a persistent Chromium process across sequential runs.
The browser auto-terminates after idle timeout (default 60s, configurable via `QUARRY_BROWSER_IDLE_TIMEOUT`).
`--browser-ws-endpoint` / `QUARRY_BROWSER_ENDPOINT` takes priority over transparent reuse when set.
When an external endpoint is configured, a pre-run health check verifies the browser is reachable.
See [Container Usage](docs/guides/container.md) for multi-crawler deployment patterns.

**Module resolution:**

| Flag | Description |
|------|-------------|
| `--resolve-from <path>` | Path to `node_modules` directory for ESM resolution fallback (monorepo/container support) |

When scripts import workspace packages that are not resolvable from the
script's directory, `--resolve-from` registers an ESM resolve hook to fall
back to the specified `node_modules`. See the [CLI contract](docs/contracts/CONTRACT_CLI.md).

**Validation:**

| Flag | Description |
|------|-------------|
| `--dry-run` | Validate script loadability without executing a run (no browser, no storage) |

When `--dry-run` is set, only `--script` and `--run-id` are required. Storage,
policy, proxy, and adapter configuration are skipped entirely. The executor
loads the script module (with `--resolve-from` hook if configured), validates
the default export and hook signatures, and reports the result. Exit 0 = valid,
exit 1 = invalid.

```bash
# Validate a script loads correctly
quarry run --dry-run --script ./my-script.ts --run-id test --source test

# Validate with --resolve-from (monorepo/container)
quarry run --dry-run --script ./my-script.ts --run-id test --source test \
  --resolve-from /app/node_modules
```

**Advanced flags (development only):**

| Flag | Description |
|------|-------------|
| `--executor <path>` | Override executor path (auto-resolved in the bundled binary and needed only for local development builds) |

**Storage flags (S3 / S3-compatible):**

| Flag | Description |
|------|-------------|
| `--storage-region <region>` | AWS region (uses default chain if omitted) |
| `--storage-endpoint <url>` | Custom S3 endpoint URL for an S3-compatible provider |
| `--storage-s3-path-style` | Force path-style addressing (required by many S3-compatible providers) |
| `--storage-attempt-timeout <duration>` | Longest stall of an S3 request (default `60s`). An attempt that makes no progress for that long fails, and the SDK sends it again |

### Inspect Command

```bash
quarry inspect run --storage-backend <fs|s3> --storage-path <path> \
  --source <source> --category <category> --day <YYYY-MM-DD> <run-id>
```

`inspect run` requires the same selectors as `list events` to address the
run's start and end records directly. A lookup by run ID alone would scan
run-record keys across partitions on each read or require a separate index
that stays in sync with the run records.

### Stats Command

```bash
quarry stats metrics --storage-backend fs --storage-path ./quarry-data
```

---

## Examples

All examples use local fixtures (no external network calls).

| Example | Description | Events |
|---------|-------------|--------|
| [`examples/demo.ts`](examples/demo.ts) | Minimal item emission | 1 item |
| [`examples/static-html-list/`](examples/static-html-list/) | Parse HTML fixture | 3 items |
| [`examples/toy-pagination/`](examples/toy-pagination/) | Multi-page pagination | 6 items |
| [`examples/artifact-snapshot/`](examples/artifact-snapshot/) | Screenshot artifact | 1 artifact |
| [`examples/intentional-failure/`](examples/intentional-failure/) | Error handling test | 1 item + error |
| [`examples/fan-out-chain/`](examples/fan-out-chain/) | Fan-out derived work (listing → detail) | 3 enqueue + 3 items |
| [`examples/harbor-notices/`](examples/harbor-notices/) | Harbor-notice fan-out adaptation | 3 enqueue + 3 items |
| [`examples/hooks-prepare/`](examples/hooks-prepare/) | Job filtering with `prepare` | skipped or 1 item |
| [`examples/hooks-before-terminal/`](examples/hooks-before-terminal/) | Summary emission via `beforeTerminal` | items + summary |

Run all examples:
```bash
task examples
```

### Integration Pattern Examples

See [`examples/integration-patterns/`](examples/integration-patterns/) for a polling example for downstream ETL.

### Example: Minimal Item Emission

```typescript
// examples/demo.ts
import type { QuarryContext } from "@pithecene/quarry-sdk";

export default async function run(ctx: QuarryContext): Promise<void> {
  await ctx.emit.item({
    item_type: "demo",
    data: { message: "hello from quarry" }
  });
}
```

### Example: Screenshot Artifact

```typescript
// examples/artifact-snapshot/script.ts
import type { QuarryContext } from "@pithecene/quarry-sdk";

export default async function run(ctx: QuarryContext): Promise<void> {
  await ctx.page.setContent("<h1>Hello</h1>");
  const data = await ctx.page.screenshot({ type: "png" });
  await ctx.emit.artifact({
    name: "snapshot.png",
    content_type: "image/png",
    data
  });
}
```

### Example: Skip Stale Jobs with `prepare`

```typescript
// examples/hooks-prepare/script.ts
import type { PrepareResult, QuarryContext, RunMeta } from "@pithecene/quarry-sdk";

type Job = { url: string; fetched_at?: string };

export function prepare(job: Job, _run: RunMeta): PrepareResult<Job> {
  if (job.fetched_at) {
    const age = Date.now() - new Date(job.fetched_at).getTime();
    if (age < 3_600_000) {
      return { action: "skip", reason: "fetched less than 1h ago" };
    }
  }
  return { action: "continue" };
}

export default async function run(ctx: QuarryContext<Job>): Promise<void> {
  await ctx.page.goto(ctx.job.url);
  const title = await ctx.page.title();
  await ctx.emit.item({ item_type: "page", data: { url: ctx.job.url, title } });
}
```

### Example: Emit Summary with `beforeTerminal`

```typescript
// examples/hooks-before-terminal/script.ts
import type { QuarryContext, TerminalSignal } from "@pithecene/quarry-sdk";

let itemCount = 0;

export default async function run(ctx: QuarryContext): Promise<void> {
  for (const product of ["Widget", "Gadget", "Gizmo"]) {
    await ctx.emit.item({ item_type: "product", data: { name: product } });
    itemCount++;
  }
}

export async function beforeTerminal(
  signal: TerminalSignal,
  ctx: QuarryContext
): Promise<void> {
  if (signal.outcome === "completed") {
    await ctx.emit.item({
      item_type: "run_summary",
      data: { total_items: itemCount }
    });
  }
}
```

---

## Troubleshooting

### "Module not found" for SDK

Build the SDK first:
```bash
pnpm -C sdk run build
```

### "Executor not found"

The CLI resolves the executor automatically, but you must build it first:
```bash
pnpm -C executor-node run build
```

If auto-resolution fails, specify the path manually:
```bash
./quarry/quarry run --executor ./executor-node/dist/bin/executor.js ...
```

### Chrome/Puppeteer sandbox errors (CI)

Set environment variable:
```bash
QUARRY_NO_SANDBOX=1 quarry run ...
```

### "Contract version mismatch"

SDK and runtime versions must match. Rebuild both:
```bash
task build
```

### Storage path errors

- **FS backend**: Path must be a writable directory
- **S3 backend**: Format is `bucket/prefix`, credentials via AWS default chain

### JSON import attribute error

If the executor crashes with:
```
Module "file:///path/to/data.json" needs an import attribute of "type: json"
```

Node ESM requires an explicit import attribute for JSON modules:
```ts
// ✗ crashes under Node ESM
import data from './data.json'

// ✓ correct
import data from './data.json' with { type: 'json' }
```

This applies to your script and all of its **transitive dependencies**. Other
runtimes (Bun, bundlers, `tsx`) may accept bare JSON imports, but the Quarry
executor runs under Node ESM.

---

## Container Usage

Quarry ships container images via GHCR:

- **Full** (amd64 only): `ghcr.io/pithecene/quarry:0.22.0`, which includes Chrome for Testing and fonts
- **Slim** (amd64 + arm64): `ghcr.io/pithecene/quarry:0.22.0-slim`, which has no browser (bring your own through `--browser-ws-endpoint`)

For `docker run`, Docker Compose, and sidecar patterns, see the [container guide](docs/guides/container.md).

---

## Experimental Surface

The artifact byte path is experimental. A later release may change it
incompatibly, and v1.0 excludes it from its compatibility commitment
unless its replacement is ready first. It consists of:

- The bytes passed to `emit.artifact` and `emit.artifactWriter`, and how
  they are transmitted and stored.
- `ctx.storage.put` and `createStorageBatcher`, including the storage key
  that `put` returns.
- The IPC frames that carry them: `artifact_open`, `artifact_range`,
  `artifact_range_ack`, `file_write`, and `file_write_ack` (the
  [IPC contract](docs/contracts/CONTRACT_IPC.md)).
- The stored artifact Volumes, the artifact chunk records of earlier runs,
  and the sidecar files (the [storage contract](docs/contracts/CONTRACT_LODE.md)).

The `artifact` event, including its stored commit record, is not
experimental.

---

## Known Limitations (v0.22.0)

1. **Single executor type**: Only Node.js executor supported
2. **No built-in retries**: Retry logic is caller's responsibility
3. **Artifact reads go through the CLI**: `quarry list artifacts` lists a run's artifacts, and `quarry read artifact` writes one artifact's bytes, whole or by range. The SDK has no artifact read helper, and the Go packages are not a public API (the `streaming` *ingestion policy* controls write batching, not reads)
4. **No transactional storage writes**: S3 and S3-compatible providers do not provide transactional guarantees across writes
5. **No job scheduling**: Quarry supports in-process derived work via `--depth` but is not a scheduler. External orchestration is the caller's responsibility
6. **Puppeteer required by default**: a script runs in a browser context unless its run declares none with `--no-browser`, which needs neither Puppeteer nor a Chromium (`CONTRACT_RUN.md` § Runs Without a Browser)
7. **Adapters and sinks**: Quarry provides a webhook adapter, a Redis Pub/Sub adapter, and a Redis Streams event sink. It has no orchestration host. A Temporal activity can call the Quarry runtime directly, as the [Temporal guide](docs/guides/temporal.md) describes. See the [integration guide](docs/guides/integration.md).
8. **Fan-out partition defaults**: Child runs inherit the root run's `--source` and `--category` unless overridden via `emit.enqueue({ source, category })`. Overrides apply to individual child runs only and do not propagate to grandchildren.
9. **Fan-out target resolution**: `target` in `emit.enqueue()` is resolved as a file path relative to CWD (same as `--script`). Target resolution semantics may change in a future release. Config-based logical names are under consideration.
10. **Stored-data reads**: `quarry list runs`, `quarry list events`, `quarry list artifacts`, `quarry read artifact`, `quarry inspect run`, and `quarry stats metrics` read storage and require `--storage-backend` and `--storage-path`. The SDK's `listRuns` and `readRun` call the `quarry` CLI, so the CLI must be installed (§ Reading Runs).
11. **Runs written before v0.14.0**: These runs have no run records until `quarry index rebuild` backfills them. A backfilled run has no start time or recorded outcome, and its state follows its terminal event.
12. **Cost on large datasets**: an unscoped `quarry stats metrics` reads every snapshot manifest, and prune time on a large dataset has no measured bound. The Known Limitations of the 0.22.0 section of [CHANGELOG.md](CHANGELOG.md) describe both.

---

## Storage Configuration

Storage is a **Quarry-level** concern. The underlying Lode subsystem is internal.

### Filesystem Backend

```bash
--storage-backend fs \
--storage-path /var/quarry/data
```

Data is stored in Hive-partitioned layout:
```
/var/quarry/data/
  datasets/quarry/partitions/
    source=my-source/
      category=default/
        day=2026-02-03/
          run_id=run-001/
            event_type=item/
              <data objects>   # zstd-compressed JSONL in new datasets
```

Read the data through `quarry list events` or Lode: the reader decompresses
each data object with the compressor its snapshot's manifest records and
verifies a digest when the manifest records one.

### S3 Backend

```bash
--storage-backend s3 \
--storage-path my-bucket/quarry-data \
--storage-region us-east-1
```

Uses AWS default credential chain. IAM permissions required:
- `s3:PutObject`
- `s3:GetObject`
- `s3:DeleteObject`
- `s3:ListBucket`

### S3-Compatible Providers

Quarry supports S3-compatible storage providers via custom endpoint and path-style flags:

```bash
--storage-backend s3 \
--storage-path my-bucket/quarry-data \
--storage-endpoint https://s3.example.com \
--storage-s3-path-style
```

Set credentials via environment variables:
```bash
export AWS_ACCESS_KEY_ID=<access-key>
export AWS_SECRET_ACCESS_KEY=<secret-key>
```

---

## Downstream Integration

Quarry is an extraction runtime, not a full pipeline. For triggering downstream
processing after runs complete, see the [integration guide](docs/guides/integration.md).

### Reading Runs

The functions `listRuns` and `readRun` read persisted runs from Node.js programs, such as
an ETL job that ingests finished runs. They run the `quarry` CLI
(`list runs` and `list events` with `--format json`, as the [CLI contract](docs/contracts/CONTRACT_CLI.md) defines them) and
return its JSON, so they read exactly what the CLI reads. The `quarry` executable must
be installed, and `quarryPath` names it when it is not on `PATH`.

```typescript
import { listRuns, readRun } from "@pithecene/quarry-sdk";

const storage = { backend: "s3", path: "my-bucket/quarry" } as const;

let after: string | undefined;
do {
  const page = await listRuns({ storage, source: "demo", state: "succeeded", limit: 100, after });
  for (const run of page.runs) {
    const { events } = await readRun(
      { source: run.source, category: run.category, day: run.day, runId: run.run_id },
      { storage },
    );
    // Ingest the events, which are in sequence order.
  }
  after = page.next;
} while (after);
```

- `storage` takes the CLI storage flags: `backend`, `path`, and,
  optionally, `dataset`, `region`, `endpoint`, and `s3PathStyle`.
- `listRuns` takes the selectors `source`, `category`, and `day` (each requires
  the one before it), `state`, `limit`, and `after` (a previous page's
  `next`). Runs are ordered by source, category, day, and run ID.
- Run states are `succeeded`, `failed`, and `unterminated` (no end
  record). A run backfilled by `quarry index rebuild` has no recorded
  outcome: its state follows its terminal event, and `backfilled` is
  `true`. Select `succeeded` to ingest only successful runs.
- A CLI failure (a non-zero exit, a missing executable, or invalid output)
  rejects with `QuarryReadError`, which carries `exitCode` and `stderr`. An
  option given as an empty string also rejects before the CLI runs,
  because the CLI would treat it as absent (for example, reading the
  default dataset or all sources).
- `signal` (an `AbortSignal`) aborts a read and terminates the CLI process.
- A notification's `locator` (`NotificationLocator`) reads its run unchanged:
  `readRun(event.locator.run, { storage: event.locator.storage })`. It carries no
  credentials, which the reader's environment supplies, and authorizes no access:
  check it against the storage that the consumer permits before reading.

**Built-in adapters**: `--adapter webhook` sends an HTTP POST, and
`--adapter redis` publishes to a Redis pub/sub channel, after each run whose records Quarry
confirmed in storage. A run that cannot be located sends none, and the CLI warns.
See adapter flags above.

**Event sinks**: `--event-sink redis` streams every event to a Redis
Stream in real time during the run. Can be combined with adapters for both
real-time event streaming and post-run notification.

**Fallback pattern**: Polling-based triggers with idempotent checkpoints.

---

## Version Information

```bash
quarry version
# 0.22.0 (commit: ...)
```

SDK and runtime versions must match (lockstep versioning).

### Distribution Channels

| Component | Channel | Install |
|-----------|---------|---------|
| CLI binary | GitHub Releases | `mise use github:pithecene/quarry@0.22.0` |
| Container (full, amd64) | GHCR | `docker pull ghcr.io/pithecene/quarry:0.22.0` |
| Container (slim, multi-arch) | GHCR | `docker pull ghcr.io/pithecene/quarry:0.22.0-slim` |
| SDK | JSR | `npx jsr add @pithecene/quarry-sdk` |
| SDK | GitHub Packages | `pnpm add @pithecene/quarry-sdk` |
