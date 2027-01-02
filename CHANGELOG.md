# Changelog

This file records every notable change to Quarry.

This changelog follows the format of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and Quarry adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Changed

- **Quarry requires Lode v0.20.2**: Lode v0.20.1 and v0.20.2 upgrade `github.com/klauspost/compress`, `github.com/andybalholm/brotli`, and `golang.org/x/sys` to releases that fix known vulnerabilities. Quarry v0.22.2 already builds with the fixed versions of all three, so its reads, writes, and prunes behave as before.

---

## [0.22.2] - 2026-12-29

### Security

- **Binaries and images build with Go 1.27.5**: v0.22.1 used Go 1.27.3, whose standard library has five known vulnerabilities in code that Quarry calls: GO-2026-6859, GO-2026-7038, GO-2026-7049, GO-2026-7051, and GO-2026-7052. They concern `net/http` and `encoding/json`, and Go 1.27.5 fixes all of them.
- **Images run Node.js 24.24.0**: the images held Node.js 24.13.0. The later 24.x releases fix vulnerabilities in TLS, HTTP, HTTP/2, and DNS, among others.
- **Images pin `ws` 8.23.4**: Puppeteer uses `ws` to talk to the browser. In releases before 8.23.0, a peer that floods the connection with pings can exhaust the memory of the process (GHSA-37g9-w4hg-h9qr, Dependabot #64).
- **Go modules**: Quarry upgrades `github.com/andybalholm/brotli` to v1.2.8 (GO-2026-6888) and `golang.org/x/sys` to v0.44.0 (GO-2026-5024). `govulncheck` finds no call from Quarry to the vulnerable code of either module.
- **Development tools**: Vite 7.3.8 (GHSA-p4f5-76q4-ffq7, Dependabot #67) and `semver` 7.8.6 (GHSA-rfgr-cjwv-66j6, Dependabot #68) resolve two advisories in the development dependencies. No Quarry binary or SDK package contains either of them.

### Upgrade Notes

- **Scripts that bring their own Puppeteer**: an installation outside the images resolves its own `ws`, and so does a container that mounts a `node_modules` directory with Puppeteer in it. Check that `ws` is 8.23.0 or later there.
- **Installations outside the images**: they use their own Node.js. Upgrade it to the current security release of its line.
- **Programs that import Quarry**: they take the standard library of their own Go toolchain. Build them with Go 1.27.5 or later.

---

## [0.22.1] - 2026-12-13

### Fixed

- **Redis delivery stays within its retry budget**: the Redis adapter and the Redis Streams sink now make one delivery attempt and at most `--adapter-retries` or `--event-sink-redis-retries` more. Earlier, the Redis client added three retries of its own to every attempt, or as many as a `max_retries` option in the URL stated. A sink with `--event-sink-redis-retries 2` could then send one batch 12 times where the setting allows 3, and an adapter with `--adapter-retries 0` could publish 4 times.

### Security

- **A crafted zstd frame no longer crashes a read**: Quarry upgrades `github.com/klauspost/compress`, which it uses through Lode, to v1.20.2. That release resolves GHSA-fpmh-frq8-7rj8 (Dependabot #66). In earlier releases of that module, a crafted zstd frame made the decoder panic. The decoder now returns an error.

### Upgrade Notes

- **Redis delivery retries**: on an error that the Redis client used to retry, such as a server that is still loading its dataset, Quarry now makes fewer attempts than before. Raise `--adapter-retries` or `--event-sink-redis-retries` when a deployment relied on the extra attempts. Quarry still accepts a `max_retries` option in a Redis URL, and the option no longer changes the count. A sink that sets an expiry on its stream key attempts it once and does not retry a failed attempt.

---

## [0.22.0] - 2026-12-01

### Added

- **`quarry prune --progress`**: the prune reports each phase (`discovery`, `runs`, `end-records`, `sweep`), its run counts, and its outcome on stderr while it runs. The counts match the report, a dry run says "would prune", and no line holds a run key or an error message. Stdout and every prune decision stay the same. Library callers set `retention.Options.Progress`. `CONTRACT_CLI.md` § prune states the flag.

### Changed

- **Quarry requires Lode v0.20.0**: Lode v0.20.0 adds experimental progress observers to `inspect.VerifyDataset` and `maintain.MigrateIndexFirst`. Its format `1.3.0` upgrade rule now matches Quarry's. Before the earlier of a dataset's first format `1.3.0` commit and its migration, stop every process that predates format `1.3.0` and can mutate the dataset, and keep each one excluded from then on. Quarry's reads, writes, and prunes behave as before.

### Fixed

- **The v0.21.0 upgrade notes no longer claim that older releases reject format `1.3.0`**: no older release supports the format, and operators cannot rely on one to refuse it. Lode v0.18.7, which Quarry v0.20.4 uses, checks no list of allowed format versions and ignores unknown manifest fields. An older writer can append commits without partition references, and an older maintenance process expires or sweeps a dataset whose references it does not know. `CONTRACT_LODE.md` § Writer Settings states the exclusion, cutover, and restore rules.

### Known Limitations

- **An unscoped `stats metrics` reads every snapshot manifest**: without `--run-id`, the query loads the manifest of every snapshot in the dataset. Its cost grows with the dataset's history, while its answer depends only on the runs that ended last. A consumer reported that the unscoped query on its dataset timed out after 300 seconds. No test reproduces that report. `docs/guides/benchmarks.md` § `stats metrics` Request Cost counts the query's calls on synthetic data.
- **Prune time on a large dataset has no measured bound**: a consumer stopped a prune dry run on its dataset after one hour without a result. That run shows neither how long such a prune takes nor whether this release shortens it, and no test measures prune time at that size. `quarry prune --progress` reports the phase that a running prune is in.

### Upgrade Notes

- **From v0.20.4 or earlier**: Quarry v0.21.0 and later write manifest format `1.3.0`, including on their first commit to an existing dataset. Before the earlier of that commit and `maintain.MigrateIndexFirst`, stop every older process that can mutate the dataset, Quarry writers and prunes included, and keep each one excluded from then on. Otherwise, leave the dataset untouched and cut over to a new dataset that the older processes cannot reach. `CONTRACT_LODE.md` § Writer Settings states the procedure.
- **After a migration**: `inspect.VerifyDataset` reporting `Healthy()` and `IndexComplete` shows structural completeness. The dataset's `IndexComplete` returns true only once `index-complete.json` exists. Until then, a run read takes Lode's unfiltered snapshot listing, and a prune takes it once, then refreshes from manifest keys. A completed migration writes the marker. One that stopped after its activation commit and before the marker leaves this state, and running `maintain.MigrateIndexFirst` again writes the marker.

---

## [0.21.0] - 2026-11-29

### Changed

- **Run reads and prunes use Lode's partition reference index**: Quarry now requires Lode v0.19.0. On an index-complete dataset, `list events`, the SDK's `readRun`, the artifact commands, `inspect run`, and `quarry prune` read only the selected run's partition references and canonical manifests (`RequireComplete`). When Lode reports `ErrIndexIncomplete`, Quarry falls back to Lode's unfiltered snapshot listing so reads and prunes see every committed snapshot. `CONTRACT_LODE.md` § Run Contents states the rule.
- **New dataset commits write manifest format `1.3.0`**: Quarry reads `1.0.0`, `1.1.0`, and `1.2.0` datasets in place, while new commits write Lode manifest format `1.3.0` (`"index-first-v1"`). Quarry v0.20.4 and earlier do not support it or reliably refuse it. Before the first `1.3.0` commit or `maintain.MigrateIndexFirst`, whichever comes first, stop and exclude every older process that can mutate the dataset, Quarry writers and prunes included. Otherwise, cut over to a new dataset. After migration, run `inspect.VerifyDataset` to confirm `Healthy()` and `IndexComplete`. `CONTRACT_LODE.md` § Writer Settings states the procedure.

### Fixed

- **`stats metrics` takes `--read-timeout`**: the command bounded its whole read of storage at 30 seconds, and no flag changed that bound. Without `--run-id`, a dataset of 96,545 snapshots failed after 30 seconds on every attempt. The command now takes `--read-timeout` with the five-minute default of `list runs`. `CONTRACT_CLI.md` § `stats metrics` states the flag.

---

## [0.20.4] - 2026-11-27

### Changed

- **Prune reads less during expiry**: Quarry now requires Lode v0.18.7. Its expiry no longer reads a snapshot's manifest twice to write a new tombstone, and each dry `Expire` call reads the head pointer once, where it read it before every snapshot. A live run keeps every check before it deletes. On 14,834 snapshots, a prune dry run that selected 32 runs took 989 seconds on v0.20.3. With this change and the fix for a late commit of an older writer, it took 815 seconds, with the same result.

### Fixed

- **Prune sees a late commit of an older writer**: a writer before canonical manifests commits a snapshot with partition manifests alone. When one committed to a run during a prune, after the run's first read, the prune's later reads missed it and could delete the run's records and sidecar files while that snapshot remained. Each later read now also lists the run's partition manifests, and the prune keeps the run. `CONTRACT_LODE.md` § Run Contents states the rule.

---

## [0.20.3] - 2026-11-26

### Fixed

- **The storage guide names its waits**: the guide said that Quarry has no backpressure. Slow storage can block ingestion and, through IPC backpressure, a script's `emit` calls. The guide now names the waits of each policy, of `storage.put()`, and of artifact ranges, and the policy guide puts the strict wait on ingestion. Quarry's behavior is unchanged.
- **Full listings load manifests ahead**: reads that take Lode's full listing of a dataset, such as `list events`, the artifact commands, `inspect run`, `index rebuild`, and prune, loaded one manifest at a time. Quarry now requires Lode v0.18.6 and loads 128 ahead, concurrently. On a bucket of 14,834 snapshots, the listing took 67 seconds instead of 43 minutes.
- **Prune no longer reloads the dataset for each run**: prune loaded every manifest of the dataset again for each run it removed, and a large prune ran for hours. It now takes Lode's full listing once. Each later run lists the manifest keys and loads new snapshots, plus any held snapshot of the run that lost its manifest beside a tombstone key. Expiry still reads each run's manifests. `CONTRACT_LODE.md` § Run Contents states the rule.
- **Prune advice covers snapshots without their data**: when the prune kept a run for snapshots that the expiry did not find, its reason pointed to a sweep. A sweep restores only the index of a snapshot whose data remains. The reason now says to rerun the prune, and when it persists, points to the contract, which separates a repair by sweep from an expiry by ID. `CONTRACT_LODE.md` § Order of Operations states the rule.

---

## [0.20.2] - 2026-11-25

### Fixed

- **Datasets with an old empty write open again**: Quarry failed to list a dataset that held a write of no records from Lode v0.9.0, and to write to one with such a head. Quarry now requires Lode v0.18.5, which reads that snapshot as empty.
- **A file named `manifest.json` no longer blocks a new dataset**: when a run stored one before the first commit of its dataset, that commit failed and the run exited 4. With Lode v0.18.5, the filename alone no longer blocks the commit.
- **`index rebuild` reads the metrics record**: it wrote `metrics_persisted: true` for any run with a metrics partition, even without a metrics record in it. The rebuild now reads the record. It never replaces an end record, so an incorrect `true` in an existing one remains. `CONTRACT_RUN.md` § Backfilled Run Records states the rule.
- **Reads return every committed event of a run**: when a run's partition index omitted a snapshot, `list events`, the SDK's `readRun`, the artifact commands, and `inspect run` returned a part of the run as a success. Quarry now reads the dataset's committed snapshots, so one read needs one manifest of each snapshot in the dataset. `CONTRACT_LODE.md` § Run Contents states the rule.
- **Prune keeps a run whose index is incomplete**: prune expired the indexed snapshots, deleted the run's records, and left the others with no run to find them. It now keeps the run and reports the reason. A sweep past its grace period restores the index for a later prune. `CONTRACT_LODE.md` § Order of Operations states the steps.

---

## [0.20.1] - 2026-11-25

### Fixed

- **Concurrent runs retry a lost commit**: runs that committed to one dataset at once could exit 4 while a winning writer had not yet stored its manifest, and Quarry never retried that error. Quarry now requires Lode v0.18.4, which waits up to about two seconds for that manifest and then retries the commit as a conflict. A manifest that stays missing still makes the commit uncertain, and contention can still exhaust the retries. The fault dates from v0.19.0.
- **The runtime refuses a fractional artifact size**: an artifact event with the size 16.5 matched an opened size of 16, because the runtime dropped the fraction, and the artifact committed. The runtime now refuses a size that is not a whole signed 64-bit number. The SDK sends whole sizes only, so this concerns other executors. `CONTRACT_IPC.md` § Artifact Commit Semantics states the rule.
- **A script can continue after a refused `storage.put`**: when the runtime could not write a file, every later `emit` and `put` of the run failed. The run ended as `executor_crash`, even when the script caught the error. The promise now rejects with the new `StorageWriteRefusedError`, and a script that catches it continues. A script that awaits the put and lets the rejection propagate still fails its run. `CONTRACT_EMIT.md` § Error Propagation states the rule.
- **A second put no longer deletes the first file on S3**: in v0.20.0, a script that put an identical file again under another content type lost the first file on an S3 store. The store took the second upload for the first, its companion failed, and the cleanup deleted the data. A run now writes each filename once, and Quarry no longer removes the data of a file whose companion failed. `CONTRACT_EMIT.md` § Content Type states the rule.
- **A sidecar file survives a lost response**: when storage persisted the data of a `storage.put` but reported an error, the file stayed without its content type and without an inventory entry. Every retry failed because the name existed. Quarry now reads the file back, and the write succeeds when the stored bytes are its own. `CONTRACT_EMIT.md` § Content Type states the rule.

---

## [0.20.0] - 2026-11-24

### Breaking Changes

- **Runs no longer write metrics into the dataset**: the end record holds a run's metrics, and the runtime writes no `event_type=metrics` partition. `stats metrics` and `inspect run` read both, so earlier runs stay readable. A consumer that reads the partition itself must read `metrics` from `end.json`. `CONTRACT_LODE.md` § Metrics Record Storage states the rule.
- **Adapters notify only for confirmed runs**: `quarry run` sends no notification, and warns on stderr, when the start record failed or Quarry could not confirm the end record. Before, it sent one for every run, so a consumer could receive a run that readers call unterminated or do not find. `CONTRACT_INTEGRATION.md` § Invocation Ordering states the rule.
- **`quarry run` exits 4 for a success without confirmed records**: the run succeeded, and Quarry could not confirm its end record. Before, it exited 0, so a caller that read only the exit code took the run as durable. A failed run keeps its exit code. `CONTRACT_CLI.md` § Exit Codes states the rule.
- **An adapter with an endpoint path needs consent**: `quarry run` refuses to start with `--adapter` and a `--storage-endpoint` that has a path, without `--adapter-publish-endpoint-path`. Notifications now carry the endpoint, and a path can hold a secret. `CONTRACT_INTEGRATION.md` § Run Locator states the rule.
- **The Go module drops identifiers that nothing in Quarry calls**: `qlode.QuerySidecarFiles`, `LodeClient.WriteMetrics`, `EventRecord`, `ArtifactCommitRecord`, `log.SugaredLogger`, the typed event payloads in `types`, `policy.DroppableTypes`, `policy.DefaultBufferedConfig`, the storage test doubles, and a few helpers. The Go packages are not a public API. Read a run's sidecar files with `qlode.QueryRunDetails`, which returns each path as recorded. Collapse its consecutive slashes to look the object up.

### Added

- **A notification carries the locator that reads its run**: the payload's `locator` holds the run's key and its storage in the shapes that the SDK's `readRun` takes, so a consumer passes both on unchanged. The SDK exports its type as `NotificationLocator`. It carries no credentials. `CONTRACT_INTEGRATION.md` § Run Locator states the fields.
- **The exit report states `recorded`**: it reports whether Quarry confirmed both of the run's records in storage, for a success and for a failure. `CONTRACT_RUN.md` § Structured Exit Report states the field.
- **The end record holds the run's metrics and terminal summary**: `end.json` now carries the run's final counters and dimensions as `metrics`, and the terminal event's payload as `terminal_summary`. A consumer reads what a run did from one object. `CONTRACT_RUN.md` § End Record states the fields, and earlier records omit them.

### Changed

- **`stats metrics` selects the run that ended last**: it orders runs by `ended_at` of their end records, or by `ts` of an earlier release's metrics records. Before, it took the most recently committed metrics record. It reads every end record that matches its filters, so its cost grows with their number. `CONTRACT_CLI.md` § `stats metrics` states the rule.

### Fixed

- **`stats metrics` prints its documented field names in YAML**: `--format yaml` now prints names such as `runs_started_total`, and leaves out an empty `job_id` or `dropped_by_type`. Before, it printed `runsstarted`, so a consumer of those names must change. `debug resolve proxy` now leaves out a missing `username`, which it printed as `null`.
- **The runtime retries a failed write of the end record**: it reads the record back after a failed write, and writes it again when it cannot confirm the record, at most three times in all. Before, one lost response or brief outage left a finished run without its end record. `CONTRACT_RUN.md` § Failure Semantics states the rule.
- **A lost response no longer fails a sidecar file**: Quarry reads a file's `.meta.json` companion back when its write reports an error. The file succeeds with a logged warning when the bytes match. Before, the script's `storage.put()` failed although storage held both objects. The companion now also holds the `run_id`, so it never matches another run's. `CONTRACT_EMIT.md` § Content Type states the rule.
- **Pruning removes the sidecar files that a run's end record names**: the end record now names each sidecar file the run wrote as `sidecar_files`, and `inspect run` and `quarry prune` read it beside the snapshots. Before, a file written after the last commit of a run with an encoded key stayed behind. A run without snapshots keeps such files, and the report lists them as skipped. Earlier records name none. `CONTRACT_LODE.md` § Sidecar File Inventory states the rule.
- **Concurrent `flush()` calls on a storage batcher all settle**: each call now waits for the writes on its own. Before, a second call replaced the first one's wait, so the first never returned.
- **A run's browser no longer outlives the run**: the executor now leads a process group that holds the browser it launches, and the runtime kills that group when the run ends. Before, a cancelled run killed only the executor process, so its Chromium kept running. A child process that held the executor's output could also keep a finished run open. `CONTRACT_IPC.md` § Executor Process Group states the rule.
- **The streaming policy's bounds hold while flushes fail**: they now count the batch that a flush is writing. Before, ingestion could fill a second buffer during each write, and a failed write put its batch back in front of it, so repeated failures grew the backlog past the bounds. `CONTRACT_POLICY.md` § Streaming Policy states the rule.
- **A run shares the reusable browser only when its launch settings match**: the server now compares the browser that the run would launch with its own. The executor reports that browser's Puppeteer modules and versions, Chrome binary, plugins, and launch arguments, and the runtime adds the executor's digest and the proxy. Before, it compared only the proxy, so a run with `QUARRY_STEALTH=0` could receive a browser launched with other settings. A run whose settings differ launches its own browser (`CONTRACT_CLI.md` § Transparent Browser Reuse).
- **Release checksum files verify beside a download**: each `.sha256` file now names the bare file. Before, it named a path under `dist/`, so `sha256sum -c` failed on a downloaded file.

### Upgrade Notes

- **Endpoint paths**: set `--adapter-publish-endpoint-path`, or `adapter.publish_endpoint_path` in the config file, when the path of your S3 endpoint holds no secret. Otherwise, run without an adapter.
- **Missing notifications**: take the outcome of a run without a notification from its exit report. `list runs` shows what storage holds of it: nothing without a start record, an unterminated run without an end record, and a finished run when both persisted unconfirmed.
- **Exit code 4**: a caller that retries on it now also retries a success without confirmed records. To extract once, read `outcome` and `recorded` from the exit report, and look the run up first.
- **Reading metrics**: read `metrics` from a run's `end.json` in place of the `event_type=metrics` partition. `quarry stats metrics` and `quarry inspect run` need no change, and runs of earlier releases stay readable.

---

## [0.19.0] - 2026-11-23

### Breaking Changes

- **`quarry inspect run` reads the run from storage**: the command now takes the storage flags and `--source`, `--category`, and `--day`, as `list events` does, and exits 1 when storage holds no such run. Before, it read no storage and printed the same invented run for any ID. The response is the run as `list runs` describes it, the policy from its metrics record, and its sidecar files. `CONTRACT_CLI.md` § `inspect run` states the shape.
- **Read commands no longer return invented data**: `list runs` and `stats metrics` now require `--storage-backend` and `--storage-path` and exit 1 without them. Before, they printed fixed stub data. `CONTRACT_METRICS.md` § Data Sources states the rule.
- **The CLI drops the commands that only printed stub data**: Quarry removes `stats runs`, `stats proxies`, `list pools`, `inspect proxy`, and `debug ipc`, whose implementations printed fixed data instead of reading anything Quarry stores. Run outcomes stay available from the run records through `list runs`. `debug resolve proxy` drops `--commit` and the `committed` field and never advances rotation. `CONTRACT_CLI.md` § Command Topology lists the commands.
- **The CLI removes `--tui`**: the removal includes the interactive views of stored data in `inspect run` and `stats metrics`. Those two views showed the same fields as `--format table`, and keeping a terminal UI for them alone would keep Bubble Tea and its dependencies for no data the table lacks. Use `inspect run --format table` and `stats metrics --format table` with the storage flags. Quarry removes Bubble Tea and its supporting dependencies.

### Added

- **New datasets use zstd and SHA-256**: Quarry creates a dataset without a head with zstd compression and a SHA-256 digest of each data object. A read verifies the digest and fails with `ErrChecksumMismatch` when the stored bytes differ. An existing dataset keeps the compressor and checksum that its head records, published or staged by an interrupted first commit, so an upgrade changes no existing dataset. `qlode.OpenDataset` refuses a layout, compressor, or checksum option with `ErrInvalidArgument`. `CONTRACT_LODE.md` § Writer Settings states the rules.

### Changed

- **Quarry adopts Lode's v1.0 API**.

  Quarry requires Lode v0.18.3 for `WithRecordedComponents`. Quarry reads datasets with manifest formats 1.0.0 and 1.1.0 in place, so an upgrade needs no migration.
- **New dataset snapshots use manifest format 1.2.0**.

  Lode v0.17.1 rejects this format. To roll back to Quarry v0.18.0 or earlier after the first format 1.2.0 write, restore the dataset to its state before that write.

### Fixed

- **`stats metrics` finds a run whose source or run ID Lode escapes**: `--source` and `--run-id` now match the escaped partition values that Lode writes, so a value such as `test source` finds its metrics record. Before, the filter compared the raw value with the escaped path and reported that no metrics records existed. `qlode.QuerySidecarFiles` matches escaped run IDs the same way, and a malformed sidecar inventory now fails it with an error that names the snapshot, where it skipped the entry before.
- **A run_result frame no longer passes a run without its terminal event**: an executor that exits 0 must emit `run_complete`, and one that exits 1 must emit `run_error`. This now holds when the executor also sends a run_result frame. Before, the frame skipped that check, so an executor that exited 0 without `run_complete` ended its run as `success`. Such a run now ends as `executor_crash`, the outcome that a run without the frame already received. `CONTRACT_IPC.md` § Outcome Status Mapping states the rule.
- **An executor's stderr no longer stalls its run**: the runtime now drains the executor's stderr while it reads stdout. Before, it read stderr only after stdout ended, so an executor that wrote more stderr than the pipe holds blocked, and its run never ended. A run keeps the last 1 MiB of stderr, after a note of the bytes it dropped.
- **The managed fan-out browser uses the run's proxy**: when a fan-out run launches its own shared browser, the browser now routes its traffic through the run's resolved proxy, like the reusable browser. Before, it launched without a proxy, and the credentials that each child applied to its pages did not route them through one.
- **Deps**: `pnpm.overrides` and the image's npm overrides now pin `basic-ftp` at 6.2.4. That release fixes a crash that a crafted MLSD directory listing causes in `Client.list()`. `deepmerge` 4.3.1, the library that `puppeteer-extra-plugin-user-preferences` uses to merge static browser preferences, has no patched release, and Quarry passes it no outside input.
- **Shared browsers load Puppeteer from `--resolve-from`**: the reusable and fan-out browsers now receive the run's module root. Before, they ignored it.
- **A max duration no longer hides an earlier failure**: a run whose ingestion failed before its deadline keeps that outcome, such as `storage_error`. Before, a deadline that passed while the runtime reaped the executor replaced it with `deadline_exceeded`.
- **The buffered policy keeps events that arrive during a flush**: a flush now removes only the events it wrote. Before, it cleared the whole buffer after the write, so the policy lost an event ingested while the sink wrote, and two flushes could write the same events. Eviction no longer takes an event that a flush is writing.
- **The streaming policy no longer stalls on a large frame**: when the next event would exceed the buffer's bounds, ingestion flushes the buffered events itself. Before, a stream with only `--flush-count` waited forever once a frame crossed the 128 MiB cap. A call whose context ends before the policy admits its event now returns instead of waiting.
- **Buffer limits count each event's real size**: the buffered and streaming policies count the length of the frame an event arrived in. Before, they counted 200 bytes plus 50 per payload field, so a 10 MiB payload counted as about 250 bytes and `--buffer-bytes` did not bound memory.
- **The buffered and streaming policies log through the run's logger**: their drop, overflow, and flush-failure logs now reach stderr with the run's identity. Before, the run gave them no logger, so these logs went nowhere.
- **A fan-out sink's refusal stays a storage error**: each mandatory sink's error now stays matchable through a fan-out. A refusal beside a host's cancellation or deadline ends the run as `storage_error`, which a retry may resolve. Before, the fan-out kept only the error text, and a cancellation made the whole failure a `policy_failure`.
- **Quarry classifies Lode's not-found and path-exists errors by type**: before, Quarry read them from the message, so a key containing `403` made a missing object read as access denied. `CONTRACT_LODE.md` § Error Classification states the order.

### Security

- **The embedded executor runs from memory**: Quarry passes it to Node over a pipe and writes no file. It loads Puppeteer and its plugins only from the script's directory and its ancestors, `NODE_PATH`, and `--resolve-from`. A package no longer loads solely because it is in one of Node's global folders. Before, Quarry extracted it to a predictable path in the shared temp directory and trusted any file of the right size there, so another local user could plant code that Quarry would run.

### Upgrade Notes

- **Puppeteer location**: for browser runs with the embedded executor, make Puppeteer reachable from the script's directory or its ancestors, `NODE_PATH`, or `--resolve-from`. A browser that Quarry launches also needs each enabled plugin's packages there. Stealth, which is on by default, needs `puppeteer-extra` and `puppeteer-extra-plugin-stealth`. Runs without a browser need no change. A copy that loaded only because it sat near the extracted executor, or in Node's global folders, no longer loads.
- **Rollback**: the first snapshot that Quarry v0.19.0 commits to a dataset, including an append to an existing one, has format 1.2.0, which Quarry v0.18.0 cannot read. `index rebuild` backfills run records without committing a snapshot. If you may roll back to v0.18.0, keep a restorable copy of the dataset from before that commit, since an older binary alone does not restore it.
- **Run inspection**: pass `--storage-backend`, `--storage-path`, `--source`, `--category`, and `--day` before the run ID. Use the run's UTC start date for `--day`. In JSON and YAML, read run fields such as `run_id` and `state` under `run`.
- **Run listings and statistics**: pass `--storage-backend` and `--storage-path` to `list runs` and `stats metrics`. For a count by state, list the runs in that state and count them, for example `quarry list runs --storage-backend fs --storage-path ./quarry-data --state failed --format json | jq '.runs | length'`. Remove `--tui` from scripts and read the `json` or `table` output.
- **Run listing output**: a script that called `list runs` without the storage flags read the stub, which returned a top-level array and accepted `--state running`. Such a script now passes the storage flags and filters by `succeeded`, `failed`, or `unterminated`, where `unterminated` means only that the run has no end record. In `json` or `yaml` it reads `.runs[]` from a page object in place of a top-level array, while `table` still prints the runs as rows. A script that already passed the storage flags needs neither change.

---

## [0.18.0] - 2026-11-12

### Breaking Changes

- **A run whose sink refuses its events ends as `storage_error`**: under every policy, an error from a sink's `WriteEvents` now ends the run with the new outcome `storage_error` and exit code 4. Earlier releases reported `policy_failure` and exit code 3, which `CONTRACT_INTEGRATION.md` maps as non-retryable. The new outcome maps as retryable, since a store's timeout or refusal is often transient. A sink error that the run's own cancellation causes keeps `policy_failure`. The end record and `runs_failed_total` carry the new outcome, and `policy.ErrSinkWrite` marks the error.

### Added

- **`retainHttpObject`**: the SDK retains an HTTP object of up to 1 GiB as one artifact. A HEAD request states the length, and Range requests of at most one range frame cover the object in order. Each answer must answer its range exactly, with the HEAD length as its total and the HEAD ETag when one exists. The helper writes each chunk at its offset and digests the whole object. On a failed check it throws `RetainHttpObjectError` with each reason and commits nothing. `CONTRACT_EMIT.md` § `retainHttpObject` states the rules.
- **Runs without a browser**: `quarry run --no-browser` and `RunConfig.NoBrowser` declare a run that needs no browser. The executor neither launches nor connects to one and never loads Puppeteer, and the runtime acquires no browser server. The script's `ctx.page`, `ctx.browser` and `ctx.browserContext` throw the new `NoBrowserError`, which names the member. A script that fetches over HTTP therefore runs without Puppeteer or a Chromium. `CONTRACT_RUN.md` § Runs Without a Browser states the rules.
- **A deadline declared per run**: `quarry run --max-duration` and `RunConfig.MaxDuration` bound a run. At `started_at` plus the max duration the runtime stops the executor, flushes the policy, and ends the run with the new outcome `deadline_exceeded` and exit code 5, which `CONTRACT_INTEGRATION.md` maps as retryable. The start record states `deadline_at`, `list runs` reports it, and `quarry prune` dates an unterminated run from it. The max duration has no default, and in a fan-out each child run declares it from its own start. `CONTRACT_RUN.md` § Run Deadline states the rules.
- **A bound of the caller's choosing on a listing's read**: `quarry list runs`, `list events` and `list artifacts` take `--read-timeout`, the bound on the whole read of storage. Its default is the five minutes of earlier releases. The strict policy writes each event as its own segment, so a listing makes two requests per event. A run of some hundreds of events on a remote store did not finish within five minutes. `CONTRACT_CLI.md` § `list runs` states the flag.

### Fixed

- **A retried S3 write that already landed no longer fails a run**: Quarry now requires Lode v0.17.1. When a transport retry met the object that its own first attempt stored, Lode refused the write as another writer's with `ErrPathExists`, and a strict run failed with "path already exists". Lode now compares the stored object with the bytes sent and treats a match as success.
- **A stalled S3 request no longer holds a run**: the S3 client set no bound on a request's progress. A store that accepted a write and never answered held a run until the connection failed. A run on Cloudflare R2 stalled 96 minutes this way. Each read or write on a store connection must now progress within 60 seconds by default, or the attempt fails and the SDK sends it again. `--storage-attempt-timeout` sets the bound for `run` and every command that reads storage. `storage.attempt_timeout` configures it for `run` through `--config`.
- **A browser server that closes before its reply counts as gone on Darwin**: when a reusable browser server closed a lease connection before the run wrote its request, Darwin could refuse the write with `ENOTCONN`. The runtime then reported a failed lease, not a missing server. It now treats `ENOTCONN` as it treats `EPIPE` and `ECONNRESET`, so the run starts a new server.

### Upgrade Notes

- **Exit codes**: a caller that retries a run by its exit code also retries on exit code 4, which `CONTRACT_CLI.md` § Exit Codes defines.

---

## [0.17.0] - 2026-11-07

### Added

- **The command `quarry read artifact` opens an artifact with five store requests**: the runtime now writes a commit index entry for each committed artifact. Each entry names the snapshot that holds the artifact's commit record, and the command reads that one snapshot. Before this release, the command read every commit record of the artifact's run. A run from an earlier release has no entries, so the command still reads all its commit records. The counter `artifact_index_write_failure_total` counts failed entry writes.

### Changed

- **A partition read loads each manifest once**: Quarry reads a partition's manifests through Lode's `Manifests`, which yields the manifests that the partition listing has already loaded. Quarry therefore loads no manifest twice when it reads a run's partition or inventories sidecar files for a prune. For a 72-artifact run without commit index entries, `quarry read artifact` opens an artifact with 223 store requests instead of 295.
- **Quarry opens an artifact at its commit index entry's snapshot**: Quarry now requires Lode v0.17.0. With Lode's `WithPinnedSnapshot`, Quarry opens a view at the entry's snapshot, not the head. Quarry also passes its Hive layout with `WithLayout` to every view, so each view reads manifests only from the segments directory. Quarry reads the artifact's Volume snapshot through `ReaderAt`, which loads the Volume manifest once and serves every range read from that load. Opening an artifact through its entry therefore costs five store requests in place of seven.

---

## [0.16.1] - 2026-11-03

### Fixed

- **Puppeteer alone suffices with no plugin enabled**: the executor loaded `puppeteer-extra` for every launched browser, so a project that set `QUARRY_STEALTH=0` still had to install it and its transitive packages. It now loads `puppeteer-extra` only while a configuration enables a plugin. The SDK no longer declares `puppeteer-extra` as a peer, and nothing in the SDK imports it.

---

## [0.16.0] - 2026-11-02

### Added

- **Artifact reads through the CLI**: `quarry list artifacts` lists a run's artifacts as their commit records describe them, with their storage and digest. `quarry read artifact` writes one artifact's bytes to a file or to stdout, whole or by range, from its Lode Volume or the chunk records of an earlier run. Quarry checks a whole read against the digest of the commit record. Any program can therefore read artifacts, in any language. `CONTRACT_CLI.md` § `read` states the rules.

### Fixed

- **Artifacts of runs before 0.15 read back whole**: a commit record that Quarry 0.14 wrote states a size of 0 for an artifact of any size. `quarry/reader` therefore read every chunk-stored artifact of such a run as empty and reported no error. The reader now takes the size from where the artifact's last chunk ends, and it refuses an artifact whose chunks no last chunk ends at its size. `CONTRACT_LODE.md` § Commit Record Schema states the rule.

---

## [0.15.0] - 2026-11-01

### Breaking Changes

- **The removal of `--flush-mode`**: the buffered policy's three flush modes differed only in how a flush ordered artifact chunk writes against event writes. With artifact bytes in Lode Volumes, a flush writes the buffered events once and keeps the whole buffer on failure, so this release removes the flag, the `policy.flush_mode` key of the config file, and `policy.FlushMode`. A run that passes the flag or the key fails to start.
- **Policies and sinks handle events only**: `policy.Policy` loses `IngestArtifactChunk`, `policy.Sink` and `lode.Client` lose `WriteChunks`, `policy.Stats` loses `TotalChunks` and `ChunksPersisted`, and this release removes `policy.NewCompositeSink` and the `types.ArtifactChunk` family. A custom sink implements `WriteEvents` and `Close`. The executor package no longer exports the chunk codec.

### Added

- **`emit.artifactWriter`**: a script writes an artifact too large to hold whole one range at a time. It declares the length and an optional SHA-256 up front, and `writeAt` resolves once the runtime commits the range. `commit` emits the artifact event once the ranges cover the artifact. The SDK refuses an invalid range or an early commit with `ArtifactWriterError`, and a refused range's `ArtifactRangeRefusedError` gains `offset`. `CONTRACT_EMIT.md` § `artifact` states the rules.
- **Artifact reads in `quarry/reader`**: `ListArtifacts` returns a run's artifacts as their commit records describe them, and `OpenArtifact` returns one artifact's bytes as a stream and by range. The reader reads the bytes from the Lode Volume that a commit record names, or from the chunk records of a run that an earlier release wrote. `OpenArtifact` returns the new `ErrArtifactNotFound` for an artifact the run never committed and `ErrArtifactIncomplete` when the stored bytes do not cover the artifact.

### Changed

- **Artifact bytes live in Lode Volumes**: the runtime stores each artifact as one Lode Volume under `artifacts/<dataset>/<run key>/volumes/<artifact_id>/` and commits each range as it arrives. The commit record gains `storage`, `volume_snapshot_id`, and `sha256`, the digest the runtime computed. An empty artifact has no Volume. A run that ends without an artifact's event loses that artifact's Volume, and the run report counts the artifact as orphaned. `list events` no longer decodes artifact bytes. `CONTRACT_LODE.md` § Artifact Storage states the layout and the record.
- **Artifact frames**: the executor sends an artifact as an `artifact_open` frame that states its size, `artifact_range` frames of at most 8 MiB in any order, and the `artifact` event. The runtime answers each range with an `artifact_range_ack` once Lode commits the range, so `emit.artifact()` resolves on durable bytes, and it refuses an artifact above 1 GiB on open. This release retires the `artifact_chunk` frame, and the run report counts `ranges` where it counted `chunks`. `CONTRACT_IPC.md` § Artifact Frames defines the frames.
- **Prune removes artifact Volumes**: a run that `quarry prune` removes loses its artifact Volumes after its sidecar files and before its records. With `--sweep-grace`, the sweep also removes the Volumes of runs without a start record once their day is older than the grace period. A dry run reports what the prune does, and a Volume written during the prune keeps the run's records. The report gains `volumes`. `CONTRACT_LODE.md` § Run Retention states the order, and § Storage Layout marks each prefix as Quarry's or Lode's.
- **Prune dates a run by its Volume commits**: an unterminated run's age runs from the later of its last dataset snapshot and its artifact Volumes' last commits, pending ones included. A run that writes only an artifact for a while is therefore not selected. The prune reads each head through Lode's `volume.Head`, so the Volume of an artifact whose event never arrived counts too. A Volume whose head Lode cannot tell keeps the run. `CONTRACT_LODE.md` § Selection states the rule.

### Fixed

- **Runs commit on Hetzner Object Storage**: a run whose storage is a Hetzner bucket committed only its first snapshot, and every write after it failed with a snapshot conflict. Hetzner refuses the quoted ETag that the S3 adapter sent in `If-Match`, and Lode v0.13.0 sends the bare value, which AWS S3, Cloudflare R2, and Hetzner accept.
- **A retried artifact range completes its commit**: a range whose commit failed after Lode advanced the Volume's head pointer could never succeed on a retry. Lode refused the retry as a commit without new blocks, so the range stayed refused and the artifact failed. Lode v0.14.0 completes the pending commit when the retry arrives, so the range commits and the artifact finishes.

### Upgrade Notes

- **Flush mode**: remove `--flush-mode` from `quarry run` commands and `flush_mode` from the `policy` section of config files.
- **Custom sinks**: drop `WriteChunks` from a `policy.Sink` or `lode.Client` implementation, and read artifacts through `quarry/reader` rather than from chunk records.
- **Executors**: send an artifact as `artifact_open` and `artifact_range` frames and wait for each `artifact_range_ack`. The bundled executor already sends and waits this way.

---

## [0.14.2] - 2026-10-28

### Fixed

- **A run whose artifact chunk is at the IPC maximum reads back**: `list events` on a run that committed an 8 MiB chunk failed with `bufio.Scanner: token too long`. Lode v0.12.0 bounded a JSON Lines record at 10 MiB, and the chunk's record is about 11 MiB. Lode v0.12.2 lifts the bound. `CONTRACT_LODE.md` § Read-Back Invariant states that the run's readers read every record that the runtime commits, whatever the size of its chunks.

---

## [0.14.1] - 2026-10-25

### Added

- **`quarry init`**: Creates a script project in a directory, by default the current one. Its `package.json` is an ES module package that depends on the SDK at the CLI's version and on the Puppeteer packages the executor loads. It also writes an `.npmrc` with the JSR registry, a `mise.toml` that pins the CLI, a `.gitignore`, and an example script, and it creates the storage directory. It never overwrites a file and installs nothing, and its output lists the commands to run next. `CONTRACT_CLI.md` § init defines it.
- **The Node.js floor of a new project**: A project that `quarry init` creates requires Node.js 22.18 or later, excluding 23.0 through 23.5. Its `.npmrc` sets `engine-strict`, so `npm install` fails on an earlier Node.js before it installs anything.

### Changed

- **Experimental surface**: The artifact byte path is experimental. `PUBLIC_API.md` § Experimental Surface defines it: artifact bytes, `ctx.storage.put` and `createStorageBatcher`, the `artifact_chunk`, `file_write`, and `file_write_ack` frames, and the stored chunk records and sidecar files. v1.0 excludes it from its compatibility commitment unless its replacement, which streams bytes into Lode Volumes (#255), is ready first. The `artifact` event and its commit record are not experimental, and behavior is unchanged.
- **Metrics contract**: `CONTRACT_METRICS.md` § Data Sources states which read commands read storage today (`stats metrics`, `list runs`, and `list events`) and that the others return stub data. It no longer claims that every `stats` command reads Lode through a global reader configuration, which never shipped.
- **Docs**: `IMPLEMENTATION_PLAN.md` records what v0.13.6 and v0.14.0 shipped. Retention shipped as `quarry prune`, and Lode v0.12.0 enforces each dataset's compressor, so the plan drops the `quarry.json` pin. The items v0.14.0 did not ship, among them the storage key in `file_write_ack`, the run deadline, and the compressor option, appear under Carried Forward.
- **Docs**: The documentation follows its audiences. The implementation plan, the release readiness records, and the ingress models exploration move to `docs/plans/`, and `CLI_PARITY.json` moves to `docs/maintainers/`.
- **Contracts**: The contracts state invariants only. They no longer mark the release that introduced a section, restate the experimental standing that `PUBLIC_API.md` § Experimental Surface defines, or list planned adapters and hosts.
- **Contracts**: Every contract's title takes the form "Quarry <Subject> Contract" and opens with "This document defines". The title of `CONTRACT_LODE.md` reads "Quarry Lode Storage Contract".
- **Docs**: Each guide opens with its subject, and references between documents are links named for the document they open. The emit guide absorbs the streaming guide (§ Streaming and Backpressure), and this release removes the overview guide, which repeated the README. Its list of components moves to the README.
- **Release markers and retries**: The guides and `PUBLIC_API.md` lose the release markers in their headings, and the integration guide loses the pre-v0.5.0 wrapper pattern. The run guide states that Quarry does not retry runs, and the README no longer says that the runtime manages retries.
- **Docs**: The README, `PUBLIC_API.md`, the guides, the contracts, and this changelog follow Chicago style: no semicolons or dashes as sentence punctuation, no contractions, active voice where an agent acts, and headline-style headings. A heading that is a command or a field in code font remains that name.
- **Docs**: Examples no longer name particular vendors or subjects. The documentation describes S3-compatible providers generically, with `https://s3.example.com` as the example endpoint, the proxy examples use a placeholder provider, and the README pipeline extracts the catalog of an example store. The CLI help for `--storage-endpoint` and `--storage-s3-path-style` changes to match.
- **Docs**: The README quick start runs end to end. It creates a script project, installs the CLI into it with `mise use`, and installs the SDK and the Puppeteer packages the executor loads (`puppeteer`, `puppeteer-extra`, and `puppeteer-extra-plugin-stealth`). The example script reads `https://example.com` and types its job payload, and the guide runs it with `quarry run` and confirms the run with `quarry list runs`.
- **Docs**: The README quick start creates its project with `quarry init`, run once through `mise exec`, so a first run takes `init`, `cd`, `npm install`, and `quarry run`. A new section runs the same script in the full container image without a local Node.js project. The container guide's standalone `docker run` passes `--user` so that the run can write a bind-mounted storage directory, and `PUBLIC_API.md` points to `quarry init` ahead of its manual setup.
- **Docs**: `PUBLIC_API.md` setup matches what a run needs. The Node.js prerequisite is 22.18 or later, or 22.6 or later with `--experimental-strip-types`. The CLI installs with `mise use`, which puts `quarry` on `PATH`. The SDK step creates an ES module project and installs `proxy-agent` and then the Puppeteer packages the executor loads, and the from-source example passes `--executor` so that it resolves them from the workspace.
- **Known limitations**: Known Limitation 7 of `PUBLIC_API.md`, which covered adapters, stored-data reads, backfill, pruning, and Temporal, splits into limitations on adapters, stored-data reads, and runs written before v0.14.0. The CLI guide keeps the pruning details that it repeated.

### Removed

- **CLI stub views removed**: `quarry inspect job`, `inspect task`, `inspect executor`, `stats jobs`, `stats tasks`, `stats executors`, `list jobs`, and `list executors` no longer exist. They returned fixed stub data, and Quarry stores no jobs, tasks, or executors for them to read. The `cli/reader` package loses the matching `Reader` methods, functions, and response types, and `tui.IsTUISupported` accepts only the views that `tui.SupportedTUIViews` lists.

### Fixed

- **SDK on JSR**: The JSR package now depends on `puppeteer` with the supported range `^24 || ^25`. It previously required `^25.14.0`, the development version, because JSR derives the range of each bare npm import from `package.json` and took the devDependency. With the earlier range, `npx jsr add` installed Puppeteer 25 even on Node 22.6 through 22.11, which Puppeteer 25 does not support. `sdk/jsr.json` maps the import to the peer range, and a test keeps the two equal.
- **Metrics TUI**: `quarry stats metrics --tui` renders the metrics snapshot, grouped as run lifecycle, ingestion, executor, and storage counts. It previously showed `Unknown view type: stats_metrics`.

---

## [0.14.0] - 2026-10-24

### Breaking Changes

- **Go module path**: The Go module moves from `github.com/pithecene-io/quarry` to `github.com/pithecene/quarry`. The CLI, the SDK, the container images, and stored data are unchanged.
- **Go version**: The Go module requires Go 1.27.3 or later, the version that Lode v0.12.0 requires. Release binaries and container images are unaffected.
- **Run finalization**: `RunOrchestrator.Execute` closes the policy and writes the metrics and the run records itself, so programs that embed the runtime and fan-out child runs store the same data as the CLI. A program may write nothing for a run after its end record, so a program must no longer write metrics after `Execute`.
- **Browser discovery type**: This release removes `runtime.BrowserDiscovery`. Browser reuse no longer keeps a discovery file for the runtime to read.
- **Storage constructors**: `NewLodeClient`, `NewLodeClientWithFactory`, and `NewLodeS3Client` take a `context.Context`, because opening a dataset reads its head. Store factories are `lode.Factory[lode.RangeStore]`. `QueryLatestMetrics` and `QuerySidecarFiles` take the store factory and dataset ID in place of a dataset, and `NewReadDataset`, `NewReadDatasetFS`, `NewReadDatasetS3`, and `NewPartitionReader` give way to `OpenDataset` and `OpenView`.

### Added

- **Run records**: Each run writes a start record when it begins and an end record when it finishes, under `datasets/<dataset>/runs/<source>/<category>/<day>/<run_id>/`. The records hold the run's lineage, partition, times, and outcome. The exit report gains `run_record_error` when Quarry cannot write the end record.
- **Run listing**: Given `--storage-backend` and `--storage-path`, `quarry list runs` lists the stored runs from their run records. It filters them by `--source`, `--category`, `--day`, and `--state` and pages them with `--limit` and `--after`. `quarry list events` returns one run's events in order. A run without an end record is `unterminated`. The `quarry/reader` package offers the same reads to Go programs.
- **Run record backfill**: `quarry index rebuild` writes run records for runs stored before v0.14.0, from what the stored data shows, and marks them `backfilled: true`. A backfilled run's state follows its terminal event. `--dry-run` reports without writing, and a rerun writes only missing records.
- **SDK run reader**: `listRuns` and `readRun` in `@pithecene/quarry-sdk` list runs and read a run's events by calling the `quarry` executable, which the host must provide. A failure rejects with `QuarryReadError`.
- **Security policy**: `SECURITY.md` states how to report a vulnerability privately and which releases receive security fixes.
- **Run retention** ([#239](https://github.com/pithecene/quarry/issues/239)): `quarry prune` removes whole runs by state and age with `--succeeded-days`, `--failed-days`, and `--unterminated-days`, or one run with `--run-id`, including its sidecar files and run records. A prune keeps the run that committed last until another run commits. `--sweep-grace` also reclaims data from writes that never committed, `--dry-run` reports without removing, and a rerun resumes an interrupted prune. The `quarry/retention` package offers the same operation to Go programs.

### Changed

- **Run key validation**: `quarry run` refuses a dataset ID, source, category, or run ID that cannot form a safe storage key, such as an empty value, `.`, or `..`. It also refuses a run whose source, category, day, and run ID already have a start record.
- **Lode v0.12.0**: Quarry depends on Lode v0.12.0 at `github.com/pithecene/lode`. Snapshot IDs written from this release carry a random suffix, and each manifest records the dataset's partition keys and path names. Data files, sidecar files, run records, and the storage layout are unchanged, and Quarry v0.13.7 reads and extends datasets that this release writes.
- **Packaging**: The npm package and the container images declare their license, homepage, and source repository.
- **License**: The copyright holder is Pithecene LLC. The license, Apache-2.0, is unchanged.

### Fixed

- **Policy close**: `Close` on the buffered, streaming, and strict policies runs once, so a second call no longer flushes again. Its flush has a 30-second deadline, and a custom sink must honor context cancellation. `Close` returns `ErrCloseUnflushed` when accepted data remains unwritten, and the policy refuses data offered after `Close` begins with `ErrPolicyClosed`.
- **Browser server output**: The reusable browser server writes its diagnostics to `browser-server.log` in the discovery directory instead of the stderr of the run that launched the server. A program that reads a run's output through a pipe no longer waits for the server's idle timeout to see end of file.
- **Browser server lifetime**: The reusable browser server no longer shuts down under a run in progress. It counted only pages that had navigated, so a run whose page was still `about:blank`, or one that connected as the idle timeout expired, could lose its browser. Each run now holds a connection to the server, over a Unix socket in the discovery directory, until it ends. The server shuts down only after it has had no connection for the idle timeout.
- **Orphaned browser**: The next server to start closes a browser that a killed reusable browser server left running, as after `SIGKILL`.
- **Prune option errors**: `quarry prune` refuses options it cannot act on, such as no age flag, with the plain reason and exit code 1. It no longer renders an empty report or advises a rerun that the runtime would refuse again.
- **S3 checksum warnings**: Reads from S3-compatible stores that send no checksum no longer log a warning to stderr for each response. The SDK still validates every checksum a store sends.

### Upgrade Notes

- **Go module path**: Replace `github.com/pithecene-io/quarry` with `github.com/pithecene/quarry` in `go.mod` and in imports. Releases through v0.13.7 remain available under the former path.
- **Go version**: Build Go programs that import Quarry with Go 1.27.3 or later.
- **Storage constructors**: Pass a context to the client constructors, and replace `lode.NewFSFactory(root)` with `lode.FS(root)` and `lode.NewMemoryFactory()` with `lode.Memory()`. Read through `OpenView`, or call `QueryLatestMetrics(ctx, factory, dataset, runID, source)`.
- **Run finalization**: Set `RunConfig.Storage`, `StartedAt`, and `StorageDay`, so that `RunOrchestrator.Execute` writes the metrics and the run records. Without `Storage`, it writes neither. Then remove any metrics write that follows `Execute`, including calls to `LodeClient.WriteMetrics`.
- **Existing runs**: Once no writer older than v0.14.0 is still writing to a dataset, run `quarry index rebuild` once, so that `quarry list runs` and `quarry prune` find the runs stored before v0.14.0.

---

## [0.13.7] - 2026-10-20

### Fixed

- **CLI**: `quarry stats metrics` reads from S3-compatible providers. The S3 read path ignored the configured endpoint and path-style addressing and sent requests to AWS. It now builds its client exactly like the write path, and `stats metrics` accepts `--storage-endpoint` and `--storage-s3-path-style` like `run` (#253)
- **Packaging**: npm `latest` and the `ghcr.io/pithecene/quarry` `:latest`/`:slim` tags always point at the newest published release. Publishing an older patch release after a newer one (as with v0.13.5 after v0.13.6) no longer moves them backwards (#252)
- **Storage**: Quarry classifies storage errors by the underlying error type (filesystem permission/not-found/exists/disk-full, HTTP status of S3 responses) before message text. Previously a path or key in the message could decide the kind: a filesystem permission error under a directory containing `403` produced `ErrAccessDenied` instead of `ErrPermissionDenied`

### Security

- **Deps**: Upgrade `github.com/klauspost/compress` to v1.18.7 (transitive via Lode), resolving the `s2` integer-overflow / out-of-bounds write advisory (Dependabot #60, GHSA-259r-337f-4rfw)
- **Deps**: Remove the only path to `braces` (Dependabot #59, GHSA-vfj7-8cjw-p6xm, stack-exhaustion DoS, no patched release) by replacing `tsd` with vitest's built-in type testing. The SDK's type-level contract tests now run as `vitest run --typecheck.only` with `expectTypeOf`
- **Deps**: Upgrade puppeteer to 25.14.0 in development dependencies and the container image (Chrome for Testing 155.0.8059.79). This resolves the `extract-zip` symlink advisories (Dependabot #47, #53) for the images and the default toolchain, because `@puppeteer/browsers` 3.x no longer depends on `extract-zip`. Self-managed installs that stay on puppeteer 24 remain exposed (`SUPPORT.md` § Open Security Advisories). The SDK and executor peer range widens to `puppeteer ^24 || ^25`. Puppeteer 25 requires Node 22.12+ and needs `proxy-agent`, now an optional peer, for proxied browser downloads

---

## [0.13.6] - 2026-10-19

### Changed

- **Contracts**: `CONTRACT_INTEGRATION.md` generalizes its orchestration paradigm so that the runtime stays independent of any host, and Known Limitation 7 of `PUBLIC_API.md` states the reads that exist today and points at the planned reader
- **Deps**: Upgrade `github.com/pithecene-io/lode` to v0.10.0. Its listing API adds sorted listings on every store, `PartitionListOptions.Prefix`, `StartAfter` cursors for dataset, partition, and manifest listings, `ErrPartitionPrefixNotSupported`, and `ErrInvalidArgument` for refused option values. Upstream error messages for invalid arguments, invalid paths, and nested manifest read failures changed, and Quarry matches on sentinels, so its behavior holds. The upgrade carries an all-or-nothing filesystem `Put`, stream writes that no longer hang when `Put` fails fast, and filesystem `List` prefix matching like memory and S3

---

## [0.13.5] - 2026-10-18

### Breaking Changes

- **Packaging**: The maintainers renamed the GitHub organization from `pithecene-io` to `pithecene`. GitHub Packages and GHCR require the scope/owner to match, so the first v0.13.5 release run could not publish the npm package or the container images. They moved the `v0.13.5` tag to the commit carrying the rename and ran the release again (#246). The SDK is `@pithecene/quarry-sdk` on npm (GitHub Packages) and JSR (update imports from `@pithecene-io/quarry-sdk`), and container images are `ghcr.io/pithecene/quarry` (`:latest`, `:slim`, versioned tags). `mise install github:pithecene/quarry`. The Go module path `github.com/pithecene-io/quarry` is unchanged

### Added

- **Metrics**: Quarry now populates `lode_write_retry_total`. Quarry registers Lode's `WithRetryObserver` on the write path, so each CAS retry increments the counter. The CLI no longer prints it as "(not implemented)" and `CONTRACT_LODE.md` no longer marks it reserved

### Fixed

- **Storage**: `WrapWriteError` now wraps and classifies the `store.Put()` errors of sidecar file writes, with path context. New `ErrPathExists` sentinel covers immutability violations (`"path exists"`, `"already exists"`, `"file exists"`, `EEXIST`) (#237)
- **CLI**: `QuerySidecarFiles()` unions `sidecar_files` metadata across a run's snapshots. `InspectRunResponse` gains an `omitempty` `SidecarFileSummary` list so `inspect` can enumerate files without prefix-scanning (#237)

### Security

- **Deps**: Resolve open Dependabot alerts in the JS toolchain. Refresh dev dependencies within range (vitest 4.1.12, puppeteer 24.43.1), add explicit `vite@^7.3.7` dev dependency (auto-installed vitest peer ignored overrides), bump executor `esbuild` to `^0.28.2`, and override `esbuild` to 0.28.2 and `basic-ftp` to 6.2.3. Patches source-map-js, brace-expansion, ip-address, js-yaml, nanoid, fflate, postcss, ws, vite, vitest, esbuild, and basic-ftp advisories. `extract-zip` (via `@puppeteer/browsers`) has no upstream fix and remains open
- **Container**: The image's `deps` stage installs its own npm tree, independent of `pnpm-lock.yaml`. It now pins `puppeteer@24.43.1` with a matching Chrome for Testing 148.0.7778.97 and restates the override of `basic-ftp` to 6.2.3 as an npm root override so the shipped runtime carries the same patched dependencies
- **Deps**: Upgrade `github.com/pithecene-io/lode` to v0.9.1, which bumps `aws-sdk-go-v2/service/s3` and `eventstream` to resolve the EventStream denial-of-service advisory
- **Deps**: Bump `flatted` override to 3.4.2 (prototype pollution) (#238)

### Upgrade Notes

- **The organization's new name**: Import the SDK as `@pithecene/quarry-sdk` in place of `@pithecene-io/quarry-sdk`, pull images from `ghcr.io/pithecene/quarry`, and install the CLI with `mise install github:pithecene/quarry`.

---

## [0.13.4] - 2026-03-22

### Added

- **Storage**: Sidecar file metadata inventory. Lode snapshot `Metadata` now tracks the files that `storage.put()` writes, under the `sidecar_files` key. Downstream consumers can enumerate files for a run via `snapshot.Manifest.Metadata["sidecar_files"]` instead of prefix-scanning storage (#234)
- **Storage**: `SidecarFileRef` type. Each tracked file includes `path`, `filename`, `content_type`, and `size` fields
- **Tests**: Lode sentinel error path validation. Targeted integration tests for `lode.ErrPathExists` (immutability enforcement on double-write) and `lode.ErrNotFound` (stale snapshot ID), providing evidence for Lode V1_READINESS §5 (#234)

### Fixed

- **Storage**: Quarry flushes the file inventory only on event and metrics writes (consumer-facing commit boundaries), not on chunk writes. Keeps file refs out of artifact snapshots that consumers do not inspect for metadata (#234)

---

## [0.13.3] - 2026-03-17

### Fixed

- **Security**: Harden CI workflow permissions. Add explicit `permissions: contents: read` to `ci.yml`, `nightly.yml`, and `release-dry-run.yml`, enforcing least-privilege GITHUB_TOKEN scope (resolves 19 CodeQL code-scanning alerts) (#232)
- **Security**: Patch vulnerable transitive devDependencies via `pnpm.overrides`. `flatted` 3.4.0 (DoS), `minimatch` 3.1.4 (ReDoS), `rollup` 4.59.0 (path traversal), `basic-ftp` 5.2.0 (path traversal) (#232)

---

## [0.13.2] - 2026-03-14

### Added

- **Runtime**: `QUARRY_BROWSER_ENDPOINT` env var. Binds to `--browser-ws-endpoint` flag, enabling container Compose configs to set external browser endpoints via environment instead of mounting YAML config files (#229)
- **Runtime**: Pre-run browser health gate. Verifies external browser reachability via `/json/version` before launching the executor. Warns on failure but does not block the run, preserving compatibility with tokenized and path-prefixed browser services (#229)
- **Build**: `task version:bump V=X.Y.Z`. Single command updates all lockstep version targets, rebuilds SDK and executor bundle, and verifies lockstep (#229)
- **Docs**: Multi-crawler deployment topology and browser endpoint documentation in container guide (#229)

### Changed

- **CI**: New `sdk-lockstep` job verifies built `CONTRACT_VERSION` matches source at PR time (#228)
- **Docs**: Updated cli.md, configuration.md, CONTRACT_CLI.md, PUBLIC_API.md, CLI_PARITY.json with browser endpoint and health gate semantics (#229)

### Fixed

- **Runtime**: Browser health gate no longer hard-fails on external WS endpoints with non-root paths or query parameters. Downgraded from fatal to warning to avoid false-rejecting tokenized browser pool services
- **Build**: Release tarball now includes built SDK. Added `pnpm run build` before `pnpm pack` in release workflow (#228)
- **Build**: `scripts/version-bump.sh` and `Taskfile.yaml` version tasks now use portable sed/grep. Replaces GNU-specific `grep -P` and `sed -i` with POSIX-compatible alternatives for macOS support

---

## [0.13.1] - 2026-03-13

### Changed

- **Build**: Add `docker:build` Taskfile task. Local Docker builds now automatically embed the commit SHA via `--build-arg`
- **Build**: Extract `COMMIT` var in Taskfile. Single resolution point for all Go and Docker build paths

### Fixed

- **Build**: Embed git commit SHA in binary via ldflags. `quarry --version` now shows the short commit hash instead of `unknown` across all build paths (Taskfile, CI release, Dockerfile) (#225)
- **Docs**: Sweep stale v0.12.2 version references in README.md, SUPPORT.md, and IMPLEMENTATION_PLAN.md that the v0.13.0 release missed
- **Tests**: Update hardcoded `ContractVersion` in Redis Streams adapter test fixtures to match current release

---

## [0.13.0] - 2026-03-12

### Added

- **Integration**: Pluggable Redis Streams event sink. Publishes every event via `XADD` as the run executes, so downstream consumers watch every run's events on a single stream (#222, #223)
- **CLI**: `--event-sink` repeatable flag to activate event sinks (`lode`, `redis`). Multiple sinks fan out with independent delivery semantics (#223)
- **CLI**: Redis Streams event sink flags: `--event-sink-redis-url`, `--event-sink-redis-stream-key`, `--event-sink-redis-max-len`, `--event-sink-redis-ttl`, `--event-sink-redis-timeout`, `--event-sink-redis-retries`, `--event-sink-redis-delivery` (#223)
- **Runtime**: Fan-out event sink with per-sink delivery classification. `mandatory` sinks fail the run on error. `best_effort` sinks log warnings and continue (#223)
- **Contracts**: CONTRACT_INTEGRATION.md updated with Event Sink Model (scope, delivery semantics, failure behavior, fan-out inheritance) (#223)
- **Contracts**: CONTRACT_CLI.md updated with event sink flag specifications (#223)
- **Docs**: Integration guide updated with Redis Streams event sink section, comparison table, and YAML config example (#223)
- **Docs**: Configuration guide updated with event sink flags and YAML schema (#223)

### Changed

- **Docs**: PUBLIC_API.md updated with event sink flags and downstream integration references (#223)

---

## [0.12.2] - 2026-03-11

### Changed

- **Executor**: Annotate bare JSON import errors with actionable hint. Node ESM requires `with { type: 'json' }` but many runtimes accept bare imports. `loadScript()` now appends a clear explanation and fix (#219, #218)

### Fixed

- **Docs**: Sweep stale version references remaining after v0.12.1 (#217)

---

## [0.12.1] - 2026-03-08

### Changed

- **Lode**: Upgraded Lode dependency from v0.8.0 to v0.9.0. Adds opt-in CAS retry on snapshot conflict (#215)
- **Lode**: Write-path datasets now configured with `WithRetryCount(3)`. Concurrent runs to the same partition retry up to 3 times with jittered exponential backoff instead of failing terminally (#215, #213)
- **IPC**: Reduced IPC overhead and eliminated batcher busy-wait spin loop (#205)
- **Internal**: Extracted `iox` package for deferred-close resource cleanup helpers (#209)

### Fixed

- **CI**: Release workflow preserves existing release notes (#200)
- **CI**: JSR publish step retries on transient failures (#201)

---

## [0.12.0] - 2026-02-24

### Added

- **SDK**: `createStorageBatcher` utility for bounded-concurrency `storage.put()` pipelining. Wraps serial puts with configurable concurrency (default 16), fail-fast semantics, and `flush()` drain (#196)
- **SDK**: `ctx.memory` API. `snapshot()` returns heap, browser, and cgroup memory usage with composite pressure level. `isAbove(level)` provides boolean threshold check. Cgroup v2/v1 auto-detection (#196)
- **IPC**: `file_write_ack` frame for end-to-end storage error propagation. First bidirectional IPC frame. Backend write failures reject the `storage.put()` promise as recoverable errors (#197)

### Changed

- **Lode**: Upgraded Lode dependency from v0.7.3 to v0.8.0 (#196)

---

## [0.11.0] - 2026-02-23

### Added

- **CLI**: `--dry-run` flag for script validation without execution (#191)
- **CLI**: `--report` flag for structured exit reporting. Writes JSON report to file on exit (#189)
- **SDK**: `storage.put()` now returns `StoragePutResult` with `key` field containing the storage path (#190)

---

## [0.10.0] - 2026-02-14

### Added

- **Executor**: `--resolve-from` CLI flag for workspace module resolution. Registers an ESM resolve hook that retries bare-specifier resolution from a specified directory, preserving ESM import conditions (#178)
- **Executor**: `registerResolveFromHook()` extracted into `src/resolve-from.ts`. Centralizes hook code to prevent copy drift between executor, test fixture, and unit tests

### Changed

- **Testing**: Integration test fixture now imports production hook module instead of embedding a copy
- **Testing**: Resolve-from integration test uses unique OS temp directories (`mkdtempSync`) to prevent cross-run interference
- **Executor**: Chromium launch args centralized into `chromiumArgs()` helper (`browser-args.ts`). Idle poll evaluation extracted into pure `evaluateIdlePoll()` function (`browser-idle.ts`) with 18 unit tests

### Fixed

- **Runtime**: Detect zombie/dead browser server processes before attempting health check. Avoids wasting 2s on a connection to a dead process. Kill stale process groups only after verifying PID ownership via `/proc` cmdline check (#181, #182)
- **Executor**: Add `--disable-dev-shm-usage` to all Chromium launch paths. Prevents renderer crashes from `/dev/shm` exhaustion in containerized environments (#183, #185)
- **Executor**: Tolerate transient `/json/list` polling failures in browser server idle monitor. Requires 3 consecutive failures before exit instead of crashing on the first. Non-OK HTTP responses now correctly count as failures (#183, #185)

---

## [0.9.0] - 2026-02-13

### Added

- **SDK**: `prepare` lifecycle hook. Transform or filter job payloads before browser launch. Return `{ action: 'skip' }` to short-circuit a run without acquiring a browser (#175)
- **SDK**: `beforeTerminal` lifecycle hook. Outcome-aware hook that fires after script execution but before the terminal event, with emit still open. Useful for emitting summary items or final metadata (#175)
- **SDK**: `PrepareResult`, `PrepareHook`, `TerminalSignal`, `BeforeTerminalHook` type exports (#175)
- **Executor**: Malformed `prepare` return validation. Null, undefined, non-object, or missing `action` returns produce a diagnostic crash instead of an unhandled TypeError (#175)
- **Docs**: Lifecycle hooks documented in PUBLIC_API.md, run guide, and emit guide (#175)
- **Docs**: `CONTRACT_RUN.md` updated with lifecycle hook execution model and `prepare`-skip early return semantics
- **Docs**: `CONTRACT_EMIT.md` updated with `skipped` and `reason` fields on `run_complete` summary
- **Examples**: `hooks-prepare` and `hooks-before-terminal` runnable examples (#175)
- **Testing**: 24 new executor tests and 7 loader validation tests for lifecycle hooks (#175)

---

## [0.8.0] - 2026-02-13

### Added

- **SDK**: `createBatcher` utility for batching `emit.enqueue()` calls. Accumulates items and emits fewer, larger enqueue events with `params.items`, reducing child run count for high fan-out workloads (#170)

### Changed

- **Container**: Go module layer split and multi-stage cache mounts for faster image builds (#167)
- **CI**: Container build added to release dry-run workflow (#168)

---

## [0.7.3] - 2026-02-12

### Added

- **IPC**: Backpressure integration test that deterministically proves that the drain path runs. Spawns child, withholds parent reads until pipe fills, asserts `backpressure_events > 0` (#164)

### Changed

- **Lode**: Upgrade Lode storage library to v0.7.3

### Fixed

- **IPC**: Eliminate stdout guard proxy to fix drain deadlock. `Object.create(process.stdout)` caused `_events` divergence after listener cleanup, silently breaking drain delivery and hanging the executor under backpressure. Replaced with split contract (separate stream + writeFn) (#164)

---

## [0.7.2] - 2026-02-11

### Changed

- **Container**: Full image uses Chrome for Testing tarball instead of distro Chromium. Pins browser version to puppeteer compatibility matrix (#159)
- **Container**: Full image is now **amd64-only**. Chrome for Testing does not publish linux-arm64 builds. Arm64 users should use the slim image with an external browser sidecar (#159)

### Fixed

- **IPC**: Protect IPC channel from stray stdout writes. Third-party code (puppeteer-extra, stealth plugin) writing to `process.stdout` caused the Go `FrameDecoder` to interpret text as a length prefix, deriving payload sizes of gigabytes and blocking indefinitely. Stdout guard now captures the real `write` for IPC and redirects stray writes to stderr with a diagnostic warning (#161)
- **Container**: Retain `ca-certificates` in full runtime image. Previous purge of build-time download tools accidentally removed the TLS trust store, breaking HTTPS at runtime (#160)
- **Container**: Add `libasound2` to Chrome shared-library set. Missing ALSA dependency could cause Chrome to fail at dynamic link time (#160)
- **Container**: Fail fast when building full image on non-amd64. Prevents silent production of images with a wrong-architecture Chrome binary (#160)

---

## [0.7.1] - 2026-02-11

### Added

- **Distribution**: Containerized distribution via GHCR. `ghcr.io/pithecene-io/quarry:0.7.1` (full, with system Chromium + fonts) and `ghcr.io/pithecene-io/quarry:0.7.1-slim` (no browser, BYO Chromium via `--browser-ws-endpoint`) (#152)
- **CI**: Dockerfile lint check (`docker build --check`) in PR and main CI workflows (#152)
- **Testing**: Integration test for terminal frame visibility at pipe boundary. Pins the stdout flush race that caused false `executor_crash` classification (#153)

### Fixed

- **Executor**: Drain stdout before `process.exit()` to prevent false `executor_crash`. `process.exit()` was discarding buffered stdout data before it reached the OS pipe, causing the Go runtime to see EOF without a terminal event and classify successful runs as `executor_crash` (#153)

---

## [0.7.0] - 2026-02-10

### Added

- **Runtime**: Transparent browser reuse across `quarry run` invocations. Chromium persists as a detached process and auto-terminates after idle timeout, eliminating cold-start cost for sequential runs (#149)
- **CLI**: `--no-browser-reuse` flag and `no_browser_reuse` config option to disable transparent browser reuse (#149)
- **Runtime**: `QUARRY_BROWSER_IDLE_TIMEOUT` environment variable for configuring browser server idle timeout (default 60s) (#149)
- **Executor**: `--browser-server` mode. Self-managing browser server with idle monitoring via `/json/list` polling and graceful shutdown (#149)
- **Policy**: `streaming` ingestion policy. Combines strict's no-drop guarantee with buffered's batched write efficiency for long-running crawl workloads (#140)
- **Policy**: Configurable flush triggers: `--flush-count` (event count threshold) and `--flush-interval` (time-based periodic flush) (#140)
- **Policy**: Capacity-triggered emergency flush prevents deadlock when the internal buffer reaches its bounds before configured triggers fire (#140)
- **Policy**: Backpressure-based flow control. Ingestion blocks when buffer is full rather than dropping events (#140)
- **Proxy**: `recency_window` pool option. Maintains a ring buffer of recently-used endpoint indices and excludes them from random selection, reducing endpoint reuse (#143)
- **Proxy**: LRU fallback when recency window >= endpoint count (selection never blocks) (#143)
- **Testing**: E2E browser reuse tests gated behind `-e2e` flag for mutual test exclusivity (#149)
- **Testing**: Performance benchmarks for all ingestion policies (strict, buffered, streaming) with contention analysis (#144)
- **Infra**: yamllint added to lint pipeline via project-scoped mise (#149)
- **Docs**: Streaming policy contract section in CONTRACT_POLICY.md (#139)

### Changed

- **Metrics**: `flush_triggers` counter added to metrics snapshot. Per-trigger-type flush counts (`count`, `interval`, `termination`, `capacity`) for streaming policy observability (#140)
- **Internal**: `statsRecorder` converted from mutex-based to `sync/atomic` counters. 3.7x improvement in 8-goroutine contention benchmarks (#144)

---

## [0.6.3] - 2026-02-09

### Changed

- **Runtime**: Version mismatch errors increment `run_failed` (not `run_crashed`) and do not fire `executor_crash` metric (#132)
- **CLI**: `version_mismatch` outcome maps to exit code 3 (non-retryable, same as `policy_failure`) (#132)
- **Contracts**: `CONTRACT_RUN.md` and `CONTRACT_INTEGRATION.md` now enumerate `version_mismatch` as a fifth outcome status (#132)
- **Infra**: Migrated npm/JSR scope from `@justapithecus` to `@pithecene-io` (#137)
- **Infra**: Migrated Go module path from `github.com/justapithecus/quarry` to `github.com/pithecene-io/quarry` (#137)
- **Lode**: Upgraded to Lode v0.7.2 (`github.com/pithecene-io/lode`) (#137)

### Fixed

- **Runtime**: Quarry now classifies an SDK/CLI version mismatch as `version_mismatch` instead of `executor_crash`, with an actionable error message directing users to align their SDK and CLI versions (#132)
- **Lode**: Upgraded to Lode v0.7.1. Fixes O(n²) flush performance caused by linear snapshot ID lookups in `dataset.Write()` (pithecene/lode#108)

---

## [0.6.2] - 2026-02-08

### Added

- **CLI**: `--browser-ws-endpoint` flag. Connect to an externally managed browser instead of launching Chromium per run, eliminating ~180x cold-start overhead for multi-run workloads (#127)
- **Emit**: Per-enqueue `source` and `category` partition overrides. Child runs can target different Lode partitions via `emit.enqueue({ source, category })` (#129)
- **Docs**: Browser reuse documented in CLI guide, configuration reference, and PUBLIC_API.md (#130)
- **Docs**: Enqueue partition overrides documented in CONTRACT_EMIT.md and emit guide (#130)

### Changed

- **Runtime**: `storage.put()` now **fails fast** when the run configures no FileWriter. Previously logged a warning and silently discarded data (#128)
- **Runtime**: Metrics persistence timeout increased from 10s to 30s to match policy flush timeout (#128)
- **Docs**: Fan-out support level downgraded from `Supported` to `Experimental` in SUPPORT.md (#130)

### Upgrade Notes

- **Breaking**: `storage.put()` now returns an error instead of silently discarding data when the run configures no storage. Scripts using `storage.put()` must set `--storage-backend` and `--storage-path`. Previously, misconfigured runs would silently lose sidecar files.

---

## [0.6.0] - 2026-02-08

### Added

- **Runtime**: Fan-out operator for derived work execution. `emit.enqueue()` events now trigger child runs at runtime, enabling discovery-driven extraction chains (from a list to a detail page to an asset) without external orchestrators (#117)
- **CLI**: `--depth` flag to set maximum fan-out recursion depth (root = depth 0). Required for fan-out activation (#117)
- **CLI**: `--max-runs` flag to cap total child runs (required when `--depth > 0` as a safety rail against unbounded fan-out) (#117)
- **CLI**: `--parallel` flag to control concurrent child run execution (default: 1, sequential) (#117)
- **Docs**: Derived work execution design replacing crawl mode concept (#116)
- **Docs**: Ingress models exploration document (#115)
- **Docs**: Temporal orchestration integration and module split documentation (#114)

### Changed

- **Lode**: Decoupled Lode from `cli/reader` dependency. Cleaner module boundaries (#113)

---

## [0.5.1] - 2026-02-08

### Fixed

- **Release**: Published npm packages on GitHub Packages now include `dist/` directory. Previous releases (v0.4.1, v0.5.0) shipped empty tarballs with no type declarations or runtime code (#110, #111)

---

## [0.5.0] - 2026-02-07

### Added

- **Adapter**: Redis pub/sub adapter. Publishes `RunCompletedEvent` as JSON to a configurable Redis channel after run completion (#107)
- **Adapter**: `--adapter-channel` CLI flag for Redis pub/sub channel name (default: `quarry:run_completed`) (#107)
- **Adapter**: Redis adapter config in YAML: `adapter.channel` field (#107)
- **Adapter**: Webhook adapter. HTTP POST with retries, custom headers, timeout (#103)
- **Adapter**: `Adapter` interface and `RunCompletedEvent` type in `quarry/adapter/` (#103)
- **Adapter**: CLI flags: `--adapter`, `--adapter-url`, `--adapter-header`, `--adapter-timeout`, `--adapter-retries` (#103)
- **Contracts**: CONTRACT_INTEGRATION.md updated with runtime adapter reference, Redis and webhook (#103, #107)
- **Contracts**: CONTRACT_CLI.md updated with adapter flags including `--adapter-channel` (#103, #107)
- **Docs**: Integration guide updated with webhook and Redis adapter examples (#103, #107)
- **Docs**: Configuration guide updated with adapter section (#107)

### Changed

- **Docs**: CLI_PARITY.json updated with adapter flags and validation (#103, #107)

---

## [0.4.1] - 2026-02-07

### Added

- **Config**: `--config` flag for YAML project-level defaults. Reduces CLI flag repetition across invocations (#104)
- **Config**: `${VAR}` and `${VAR:-default}` environment variable expansion in YAML config files (#104)
- **Config**: Inline proxy pool definitions via `proxies:` key in YAML config, replacing deprecated `--proxy-config` JSON file (#104)
- **Config**: Unknown YAML keys rejected via `KnownFields(true)` to catch typos early (#104)
- **Testing**: Hardened config edge cases. Env expansion boundaries, whitespace/comments-only YAML, Duration validation, retries nil vs zero

### Changed

- **CLI**: `--source`, `--storage-backend`, `--storage-path` no longer require CLI flags when provided via `--config` file (#104)
- **CLI**: `--proxy-config` deprecated in favor of `proxies:` key in YAML config (#104)
- **Docs**: Removed premature adapter schema from configuration guide
- **Docs**: Clarified proxy job-level selection as CLI flags, not YAML config keys

### Fixed

- **Runtime**: Adapter config in YAML now emits a warning instead of being silently ignored

---

## [0.4.0] - 2026-02-07

### Added

- **Storage**: `ctx.storage.put()`. Sidecar file uploads via Lode Store, enabling scripts to write files directly to addressable storage paths outside the event pipeline (#99)
- **IPC**: New `file_write` IPC frame type for file transfer from the executor to the runtime (#99)
- **SDK**: `StorageAPI` on `QuarryContext`. `put({ filename, content_type, data })` (#99)
- **Storage**: Content type persistence via companion `.meta.json` files (#99)
- **SDK**: Terminal guard enforcement on `storage.put()`. Writes rejected after `run_complete` / `run_error` (#99)
- **Contracts**: Updated CONTRACT_IPC.md and CONTRACT_EMIT.md for storage mechanics (#99)

---

## [0.3.5] - 2026-02-07

### Added

- **CLI**: `--storage-dataset` flag to override Lode dataset ID (#98)
- **Docs**: Recency window contract documentation and v0.4.0 roadmap (#95)

---

## [0.3.4] - 2026-02-07

### Added

- **Testing**: Regression test `TestNewClient_InitializesMaps` guards against nil-map constructor bugs (#92)

### Changed

- **Lode**: Extracted shared `newClient()` constructor helper to prevent future initialization drift between FS and S3 client paths (#92)

### Fixed

- **Lode**: Fixed nil-map panic in S3 client constructor. `NewLodeS3Client` failed to initialize artifact offset and chunk-tracking maps, causing runtime panic on first `WriteChunks` call (#92)

---

## [0.3.3] - 2026-02-07

### Added

- **Storage**: S3-compatible provider support. New `--storage-endpoint` and `--storage-s3-path-style` CLI flags for S3-compatible backends (#87)
- **Docs**: S3-compatible storage flags and examples added to cli.md, configuration.md, and PUBLIC_API.md (#89)
- **Docs**: S3-compatible provider support section added to CONTRACT_LODE.md (#87)

### Fixed

- **Release**: JSR now publishes TypeScript source instead of compiled dist, preserving full type information (#88)
- **CLI**: Fixed duplicate run-id in usage text (#89)

---

## [0.3.2] - 2026-02-07

### Added

- **Release**: Cross-compiled platform binaries (linux/amd64, linux/arm64, darwin/amd64, darwin/arm64) included in GitHub Releases (#82)
- **Release**: mise install support. `mise install github:pithecene-io/quarry@<version>` (#82)
- **Release**: JSR publishing via OIDC (zero-secret). `npx jsr add @pithecene-io/quarry-sdk` (#83)
- **Release**: Dual SDK distribution on JSR (public) and GitHub Packages (restricted) (#82, #83)
- **Release**: Checksums manifest (`checksums.txt`) included in every release (#82)
- **Docs**: Installation docs updated across README, PUBLIC_API.md, and SDK README (#82)

---

## [0.3.1] - 2026-02-06

### Added

- **Executor**: puppeteer-extra support with stealth and adblocker plugins (#75)
  - Stealth enabled by default (`QUARRY_STEALTH=0` to disable)
  - Adblocker opt-in via `QUARRY_ADBLOCKER=1`
  - No-sandbox mode for CI via `QUARRY_NO_SANDBOX=1`
- **Docs**: Consolidated configuration reference (`docs/guides/configuration.md`) (#81)

### Changed

- **Refactor**: Cleanup passes across SDK, executor, and Go runtime. Extract helpers, reduce duplication, declarative validation (#76, #77, #78, #79)

### Fixed

- **Build**: Stabilized embedded executor bundle sync (#80)

---

## [0.3.0] - 2026-02-06

### Added

- **Metrics**: Runtime metrics surface per CONTRACT_METRICS.md. Run lifecycle, ingestion drops, executor failures, storage write counters (#65)
- **Metrics**: Persist metrics snapshot to Lode at run end as `record_kind=metrics` record (#67)
- **CLI**: `stats metrics` subcommand with Lode-backed reader for querying persisted metrics (#68)
- **Lode**: Policy name recorded in event and artifact commit Lode records (#71)
- **Contracts**: CONTRACT_METRICS.md and CONTRACT_INTEGRATION.md added (#63)
- **Contracts**: Metrics stats persistence requirements defined (#66)
- **Docs**: Compatibility guide from Lode v0.2.0 to v0.4.1 (`docs/guides/lode-upgrade.md`) (#70)

### Changed

- **Lode**: Upgraded Lode dependency from v0.2.0 to v0.4.1 (#64)
- **Docs**: Phase 6 (dogfooding) clarified as post-release validation exercise (#70)
- **Docs**: v0.3.0 deliverables reworded. Dogfooding is a prerequisite, not a gate (#70)

### Fixed

- **Go**: Prefer `errors.New` over `fmt.Errorf` for static error strings (#69)

---

## [0.2.2] - 2026-02-05

### Fixed

- **CI**: Fixed GitHub Packages publish auth failure (ENEEDAUTH) in release workflow. Root cause was missing `actions/setup-node` with registry configuration. Fix adds `packages: write` permission, proper registry-url setup, and `publishConfig` in SDK package.json.
- **CI**: Enforced pinned pnpm via Corepack in publish workflow. Replaced global `npm install -g pnpm` with Corepack-based setup that reads `packageManager` from root package.json. Added version verification step that fails fast on mismatch.

---

## [0.2.1] - 2026-02-05

### Fixed

- **IPC**: Fixed race condition where fast-completing scripts intermittently reported `executor_crash` outcome despite successful completion ([#56](https://github.com/pithecene/quarry/issues/56)). Root cause was Go's `exec.Cmd.Wait()` closing stdout pipe before ingestion completed reading all data.

---

## [0.2.0] - 2026-02-05

### Added

- **CLI**: `--job-json <path>` flag to load job payload from file (alternative to inline `--job`)
- **Docs**: Downstream integration guide with event-bus and polling patterns
- **CI**: CLI/config parity checker validates flag documentation against implementation
- **CI**: Strict parity gate blocks merge on CLI documentation drift
- **Examples**: Integration pattern examples (SNS, handler, filesystem polling, S3 polling)

### Changed

- **CLI**: `--job` description clarified as "inline JSON object" to distinguish from `--job-json`
- **CLI**: Job payload (`--job` and `--job-json`) now **requires** a top-level JSON object. The SDK rejects arrays, primitives, and null with actionable error messages
- **CLI**: Normalized help text for job, storage, and policy flags for consistency
- **Docs**: CLI parity artifact (`docs/CLI_PARITY.json`) added as machine-checkable source of truth

### Known Limitations

- **IPC race condition** ([#56](https://github.com/pithecene/quarry/issues/56)): Fast-completing scripts may intermittently report `executor_crash` outcome despite successful completion. **Fixed in v0.2.1.**

---

## [0.1.0] - 2026-02-04

### Added

- **CLI**: `quarry run` command for executing extraction scripts
- **CLI**: `quarry inspect` command for viewing run data (read-only)
- **CLI**: `quarry stats` command for run statistics
- **SDK**: `@pithecene-io/quarry-sdk` npm package with emit API
- **Emit API**: `emit.item()`, `emit.artifact()`, `emit.checkpoint()`, `emit.log()`
- **Terminal events**: `emit.runComplete()`, `emit.runError()`
- **Storage**: Filesystem backend with Hive-partitioned layout
- **Storage**: S3 backend (experimental, requires explicit opt-in)
- **Policies**: Strict and Buffered ingestion policies
- **Proxy**: Runtime proxy configuration and rotation support
- **Executor**: Embedded Node.js executor in Go binary (~28MB)
- **Contracts**: IPC, Emit, Run, Policy, Lode, CLI, Proxy contracts frozen

### Known Limitations

- **Single executor type**: Only Node.js executor supported
- **No built-in retries**: Retry logic is caller's responsibility
- **No streaming reads**: Artifacts must fit in memory
- **S3 is experimental**: No transactional guarantees across writes
- **No job scheduling**: Quarry is an execution runtime, not a scheduler
- **Puppeteer required**: All scripts run in a browser context

### Upgrade Notes

- **Runtime requirements**: Go 1.25.6 or later builds Quarry from source. Node.js 23 or later runs scripts, and so does Node.js 22.6 or later with `--experimental-strip-types`. Development uses pnpm 10.28.2.
- **Puppeteer**: Puppeteer is a peer dependency, so a project installs it with `npm install puppeteer`.
- **Storage**: Each run requires the `--storage-backend` and `--storage-path` flags, and the filesystem backend's path must exist before a run.

---

<!-- jscpd:ignore-start -->

[Unreleased]: https://github.com/pithecene/quarry/compare/v0.22.2...HEAD
[0.22.2]: https://github.com/pithecene/quarry/compare/v0.22.1...v0.22.2
[0.22.1]: https://github.com/pithecene/quarry/compare/v0.22.0...v0.22.1
[0.22.0]: https://github.com/pithecene/quarry/compare/v0.21.0...v0.22.0
[0.21.0]: https://github.com/pithecene/quarry/compare/v0.20.4...v0.21.0
[0.20.4]: https://github.com/pithecene/quarry/compare/v0.20.3...v0.20.4
[0.20.3]: https://github.com/pithecene/quarry/compare/v0.20.2...v0.20.3
[0.20.2]: https://github.com/pithecene/quarry/compare/v0.20.1...v0.20.2
[0.20.1]: https://github.com/pithecene/quarry/compare/v0.20.0...v0.20.1
[0.20.0]: https://github.com/pithecene/quarry/compare/v0.19.0...v0.20.0
[0.19.0]: https://github.com/pithecene/quarry/compare/v0.18.0...v0.19.0
[0.18.0]: https://github.com/pithecene/quarry/compare/v0.17.0...v0.18.0
[0.17.0]: https://github.com/pithecene/quarry/compare/v0.16.1...v0.17.0
[0.16.1]: https://github.com/pithecene/quarry/compare/v0.16.0...v0.16.1
[0.16.0]: https://github.com/pithecene/quarry/compare/v0.15.0...v0.16.0
[0.15.0]: https://github.com/pithecene/quarry/compare/v0.14.2...v0.15.0
[0.14.2]: https://github.com/pithecene/quarry/compare/v0.14.1...v0.14.2
[0.14.1]: https://github.com/pithecene/quarry/compare/v0.14.0...v0.14.1
[0.14.0]: https://github.com/pithecene/quarry/compare/v0.13.7...v0.14.0
[0.13.7]: https://github.com/pithecene/quarry/compare/v0.13.6...v0.13.7
[0.13.6]: https://github.com/pithecene/quarry/compare/v0.13.5...v0.13.6
[0.13.5]: https://github.com/pithecene/quarry/compare/v0.13.4...v0.13.5
[0.13.4]: https://github.com/pithecene/quarry/compare/v0.13.3...v0.13.4
[0.13.3]: https://github.com/pithecene/quarry/compare/v0.13.2...v0.13.3
[0.13.2]: https://github.com/pithecene/quarry/compare/v0.13.1...v0.13.2
[0.13.1]: https://github.com/pithecene/quarry/compare/v0.13.0...v0.13.1
[0.13.0]: https://github.com/pithecene/quarry/compare/v0.12.2...v0.13.0
[0.12.2]: https://github.com/pithecene/quarry/compare/v0.12.1...v0.12.2
[0.12.1]: https://github.com/pithecene/quarry/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/pithecene/quarry/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/pithecene/quarry/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/pithecene/quarry/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/pithecene/quarry/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/pithecene/quarry/compare/v0.7.3...v0.8.0
[0.7.3]: https://github.com/pithecene/quarry/compare/v0.7.2...v0.7.3
[0.7.2]: https://github.com/pithecene/quarry/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/pithecene/quarry/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/pithecene/quarry/compare/v0.6.3...v0.7.0
[0.6.3]: https://github.com/pithecene/quarry/compare/v0.6.2...v0.6.3
[0.6.2]: https://github.com/pithecene/quarry/compare/v0.6.0...v0.6.2
[0.6.0]: https://github.com/pithecene/quarry/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/pithecene/quarry/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/pithecene/quarry/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/pithecene/quarry/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/pithecene/quarry/compare/v0.3.5...v0.4.0
[0.3.5]: https://github.com/pithecene/quarry/compare/v0.3.4...v0.3.5
[0.3.4]: https://github.com/pithecene/quarry/compare/v0.3.3...v0.3.4
[0.3.3]: https://github.com/pithecene/quarry/compare/v0.3.2...v0.3.3
[0.3.2]: https://github.com/pithecene/quarry/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/pithecene/quarry/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/pithecene/quarry/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/pithecene/quarry/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/pithecene/quarry/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/pithecene/quarry/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/pithecene/quarry/releases/tag/v0.1.0
