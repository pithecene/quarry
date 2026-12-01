# Quarry Lode Storage Contract

This document defines Quarry's minimal expectations of Lode.

This is a contract document. Implementations must conform.

---

## Scope

- Defines required partition keys and layout invariants.
- Defines append-only semantics.
- Defines meaning of "consistency across policies".

Non-goals:
- Does not define Lode internal schema or storage engine.
- Does not define deduplication (downstream responsibility).

---

## Dataset Identity

Quarry writes to a Lode dataset ID that defaults to `quarry`.
The Lode dataset ID can be overridden via `--storage-dataset` on `quarry run`
and `quarry stats metrics`.

This dataset ID is a global container and is **not** the same as Quarry's
logical `category` partition key.

---

## Storage Layout

One store holds both Quarry's objects and Lode's, and each prefix in it
has one owner. Quarry reads and writes its own prefixes directly. A Lode prefix is
sealed: what lies under it is reached only through Lode's API. Listing a
sealed prefix's parent tells Quarry the names it gave, and no key in the
sealed prefix is interpreted.

| Prefix | Owner | Holds |
|---|---|---|
| `datasets/<dataset>/runs/` | Quarry | Run records (§Run Record Namespace) |
| `datasets/<dataset>/partitions/<run partition>/files/` | Quarry | Sidecar files and their `.meta.json` companions (§Sidecar File Inventory) |
| The rest of `datasets/<dataset>/` | Lode, sealed | The Dataset |
| `artifacts/<dataset>/<run key>/volumes/` | Quarry | One name per artifact ID (§Artifact Storage) |
| `artifacts/<dataset>/<run key>/volumes/<artifact_id>/` | Lode, sealed | One Volume |
| `artifacts/<dataset>/<run key>/commits/` | Quarry | One commit index entry per committed artifact (§Commit Index) |

- `<run partition>` is `source=<s>/category=<c>/day=<d>/run_id=<r>`, and
  `<run key>` is `<source>/<category>/<day>/<run_id>`, each encoded as
  §Key Encoding defines.
- Sidecar files sit inside the Dataset's partition tree, but Lode tracks
  none of them, so Quarry owns and deletes them.
- The two trees are siblings. `artifacts/<dataset>/` groups a run's
  Volumes with the run's Dataset by name only. Lode relates no Volume to
  any Dataset.

---

## Required Partition Keys

Lode must support partitioning by:
- `source` (origin system/provider, required)
- `category` (logical data type within a source, required, default `category=default`)
- `day` (derived from the run's start time, as described below)
- `run_id`
- `event_type`

Additional keys are allowed, but the above must be present.

### Partition Key Semantics

- `category` is required. If no meaningful category exists for a source,
  use `category=default`.
- `day` is derived from the **run start time**, not individual event timestamps.
  Events may extend across dates, but must remain in the run's `day` partition.

### Recommended Layout Ordering

For Hive-style layouts, the preferred order is:

```text
source / category / day / run_id / event_type
```

---

## Append-Only Semantics

- Events are **append-only**.
- No updates are required or expected. A run is deleted only as a whole,
  by retention (§Run Retention), never record by record.
- Event order within a run must be preserved.

---

## Write Retry

Quarry configures Lode with bounded CAS retry (`WithRetry(3)`) on the
write path. On `ErrSnapshotConflict`, the Lode commit is retried up to 3
times with jittered exponential backoff (10ms base, 2s max).

- Data files are written once. Only the manifest re-parent and pointer CAS
  are retried.
- Non-conflict errors are fatal (no retry).
- Each retry increments `lode_write_retry_total` via Lode's
  `WithRetryObserver` callback. The counter records retries, not write
  calls: an uncontended write contributes 0. A write that conflicts once
  and then succeeds contributes 1.

---

## Error Classification

Quarry classifies a storage failure as one kind: not found, path exists,
permission denied, access denied, disk full, timeout, throttled,
authentication, or network, or an unclassified storage error. The
classified error keeps the original in its chain, so `errors.Is` matches
both the kind and the original error.

- A typed error decides the kind before any message: the Lode library's
  `ErrNotFound` and `ErrPathExists`, the `io/fs` permission, not-exist, and
  exist errors, `ENOSPC`, and an error reporting a timeout. An HTTP status
  of 401, 403, 404, or 429 decides it too, read from the first error in the
  chain that carries a status; an unmapped status there leaves the kind to
  the message.
- The message decides only when no typed error is recognized, because a
  message embeds keys and paths whose text can match a pattern.

## Record Types

All stored records MUST include a `record_kind` discriminator field.

| `record_kind`    | Description                          |
|------------------|--------------------------------------|
| `event`          | Standard event envelope              |
| `artifact_event` | Artifact commit (manifest) event     |
| `artifact_chunk` | Artifact binary chunk, written by releases before 0.15 |
| `metrics`        | Run metrics snapshot                 |

The `record_kind` field enables downstream consumers to distinguish record
types without inspecting `event_type` or payload structure.

---

## Artifact Storage

An artifact's bytes are one Lode Volume, with the artifact ID as its
Volume ID, in a namespace of the run's own beside the datasets:

```
artifacts/<dataset>/<source>/<category>/<day>/<run_id>/volumes/<artifact_id>/...
```

- The run key components are Hive-encoded by the one key builder, as for
  run records (§Key Encoding), so a run's Volumes can neither escape the
  run nor share a prefix with another run's. The artifact ID is one path
  segment, which the runtime and Lode's `volume.New` both require.
- The namespace lies outside `datasets/<dataset>/`, which Lode owns. Run
  records sit inside the dataset's directory because they are not manifests.
- The runtime creates the Volume with the artifact's size as its total
  length before any byte arrives, stages and commits each range as it
  arrives, and keeps no artifact bytes of its own. A run that stops part
  way leaves committed snapshots that name exactly the ranges that
  arrived.
- An artifact of zero bytes has no Volume: its commit record says so.
- No run listing reads this namespace.

A run written by a release before 0.15 holds its artifact bytes as chunk
records under `event_type=artifact`, which readers still read (§Chunk
Record Schema). The runtime writes no chunk record.

### Run Contents

- On a dataset whose partition index is complete (`IndexComplete`), Quarry
  determines a run's stored contents from Lode's partition-scoped `Manifests`
  listing with `RequireComplete`, reading only the run's partition references
  and canonical manifests. A snapshot belongs to the run when it holds an
  object under the run's partition prefix.
- When Lode reports `ErrIndexIncomplete` (a dataset whose partition index can
  omit a committed snapshot), Quarry MUST determine the run's stored contents
  from Lode's unfiltered listing of committed manifests. A missing index entry
  MUST NOT produce a successful partial read, and MUST NOT let a prune remove
  the run's records while one of its committed snapshots remains.
- The rule covers events, artifacts, the sidecar inventory of snapshots,
  `index rebuild`, and prune. Reads repair nothing. `Dataset.Sweep`, which a
  prune runs when given a grace period, restores the index of a snapshot whose
  data objects remain.
- An index-complete partition listing reads only the run's partition prefix and
  its snapshots' manifests; an unfiltered fallback listing lists the dataset
  and reads one manifest of each of its snapshots. Opening an artifact through
  its commit index entry needs no listing.
- On an index-complete dataset, a prune reads only each selected run's
  partition, before and after the run's expiry, and stops with Lode's
  `ErrRemoved` once the dataset is removed. On a dataset without a complete
  index, a prune MUST NOT repeat the unfiltered listing for each run it reads:
  each of its reads of a run MUST still find every snapshot of the run that
  committed before the read, as a new unfiltered listing would, and MUST stop
  with Lode's `ErrRemoved` once the dataset is removed. Neither gives an
  atomic view of the dataset.
  A snapshot that a writer before canonical manifests commits with partition
  manifests alone counts when one of its partition manifests lies under the
  run's prefix. The ingestion engine writes one run per snapshot, so its
  snapshots always do. A new legacy snapshot that mixes runs, which only a
  writer outside the engine produces, cannot be discovered by a later read of
  a run under which it has no copy. One that an earlier read already found
  still counts.
- A read gives no frozen view of a run that is still writing.

### Commit Index

A reader that opens one artifact needs that artifact's commit record
only. The run's artifact partition holds one snapshot for each batch that
committed an artifact, and finding those snapshots reads a manifest of each
snapshot in the dataset (§Run Contents), so the cost of reading the partition
grows with both. The commit index holds one entry per committed artifact, and
each entry names the snapshot that holds the artifact's record:

```
artifacts/<dataset>/<source>/<category>/<day>/<run_id>/commits/<artifact_id>
```

- An entry is a JSON object with one member, `snapshot_id`. That member
  holds the ID of the Dataset snapshot whose `event_type=artifact`
  partition holds the artifact's commit record.
- The runtime writes an entry for each artifact commit record once the
  Dataset write that persists the record succeeds, and never before. An
  empty artifact has an entry too.
- The runtime writes each entry with a create-only `Put`. When the entry
  exists already, the runtime leaves it in place.
- A failed entry write does not fail the Dataset write, which has
  already persisted the commit record. The runtime counts the failure in
  `artifact_index_write_failure_total` (§Metrics Record Schema).
- An entry names a snapshot and states nothing else about its artifact.
  A reader takes every fact about the artifact from the commit record in
  the named snapshot.
- The reader reads the artifact partition instead when the entry is absent
  or is not an object with a snapshot ID. The reader also reads the
  partition when the snapshot holds no commit record of the artifact, and
  when retention has expired the snapshot, removed it, or deleted one of
  its data objects. To recognize an
  expired snapshot, the reader reads the snapshot's canonical manifest,
  so the reader never serves a partition manifest that an interrupted expiry left behind. When the snapshot's commit record of the artifact names chunk storage,
  the reader reads the partition as well, because the artifact's chunk
  records can lie in other snapshots.
- The reader's caller can supply an observer, and the reader reports each
  of those fallbacks and its reason to that observer.
- Because the runtime writes an entry only after the commit record
  persists, an entry proves that the record persisted. A missing entry
  proves nothing about the artifact.
- A run may hold no entries at all. For such a run, the reader reads the
  partition for each artifact.

### Chunk Record Schema

Chunk records are read, not written, from release 0.15.

| Field          | Type     | Required | Description                              |
|----------------|----------|----------|------------------------------------------|
| `record_kind`  | string   | yes      | `"artifact_chunk"`                       |
| `artifact_id`  | string   | yes      | Artifact identifier                      |
| `seq`          | int64    | yes      | Sequence number (starts at 1)            |
| `is_last`      | bool     | yes      | True if final chunk                      |
| `offset`       | int64    | yes      | Byte offset within artifact              |
| `length`       | int64    | yes      | Chunk data length in bytes               |
| `data`         | bytes    | yes      | Raw chunk data (base64 in JSON)          |
| `checksum`     | string   | no       | Chunk checksum (see Checksum section)    |
| `checksum_algo`| string   | no       | Checksum algorithm (must be `md5`)       |

### Commit Record Schema

The artifact commit event marks the artifact as complete.

| Field          | Type     | Required | Description                              |
|----------------|----------|----------|------------------------------------------|
| `record_kind`  | string   | yes      | `"artifact_event"`                       |
| `artifact_id`  | string   | yes      | Artifact identifier                      |
| `name`         | string   | yes      | Human-readable artifact name             |
| `content_type` | string   | yes      | MIME content type                        |
| `size_bytes`   | int64    | yes      | Total artifact size in bytes             |
| `storage`      | string   | no       | `"volume"`, or `"empty"` for an artifact of zero bytes. Absent in records written before release 0.15, whose bytes are chunk records |
| `volume_snapshot_id` | string | no   | With `"volume"` only: the Volume snapshot whose manifest covers `[0, size_bytes)` |
| `sha256`       | string   | no       | Hex SHA-256 of the artifact's bytes, computed by the runtime from what it committed. Present with `storage` |

The storage fields are the runtime's, not the script's. The `artifact`
event a script emits keeps its public shape, and sinks and adapters
receive it unchanged. The runtime passes the artifact's storage result
beside the envelope as a typed value, and the Lode client writes its
fields into the stored record.

A commit record that a release before 0.15 wrote can state a
`size_bytes` of 0 for an artifact of any size. Readers MUST therefore
take the size of a chunk-stored artifact whose record states 0 from its
chunks. The artifact ends where its first chunk with `is_last` ends,
because a retry can append a second copy after a complete one. A reader
MUST refuse a chunk-stored artifact when no chunk with `is_last` ends at
its size, so a stated size that disagrees with the chunks never cuts the
artifact short.

### Ordering Invariant

> The Volume snapshot that covers the whole artifact MUST be committed
> before the corresponding commit record is written.

The commit record is the commit boundary, so a reader that finds a commit
record can read the committed bytes it names. A Volume whose commit
record never follows is an orphan: the runtime removes it when the run
ends, and `quarry prune` removes what the runtime could not. For a run
written before release 0.15, chunk records precede their commit record
in the same way.

### Read-Back Invariant

> Every record that the runtime commits MUST be readable by the run's
> readers (`list runs`, `list events`, `list artifacts`, `read artifact`,
> and `stats metrics`), whatever the size of the run's artifact chunks.

A chunk record carries its data as base64 on one JSON line, so a chunk at
the IPC maximum is a line of about 11 MiB. A reader that bounds a line
below that refuses a run the runtime reported as complete. The bound on a
record is the writer's, and a reader MUST NOT add one of its own.

---

## Checksum

The `checksum` field on chunk records is **optional**.

If present:
- `checksum_algo` MUST be set to `"md5"`.
- `checksum` contains the hex-encoded MD5 digest of the chunk data.

Checksum validation is a downstream consumer responsibility.

---

## Metrics Record Storage

The runtime writes a run's metrics in its end record
([CONTRACT_RUN.md](CONTRACT_RUN.md) §End Record) and writes no metrics record. A dataset can
hold metrics records under `event_type=metrics`, and Quarry reads them. A
metrics record is never the source for a run whose end record holds metrics.

### Metrics Record Schema

Field names use the `_total` suffix to match [CONTRACT_METRICS.md](CONTRACT_METRICS.md) naming.

| Field                           | Type              | Required | Description                              |
|---------------------------------|-------------------|----------|------------------------------------------|
| `record_kind`                   | string            | yes      | `"metrics"`                              |
| `event_type`                    | string            | yes      | `"metrics"` (Hive partition key)         |
| `ts`                            | string (RFC3339)  | yes      | Run completion timestamp                 |
| `runs_started_total`            | int64             | yes      | Run lifecycle counter                    |
| `runs_completed_total`          | int64             | yes      | Run lifecycle counter                    |
| `runs_failed_total`             | int64             | yes      | Run lifecycle counter                    |
| `runs_crashed_total`            | int64             | yes      | Run lifecycle counter                    |
| `events_received_total`         | int64             | yes      | Ingestion counter                        |
| `events_persisted_total`        | int64             | yes      | Ingestion counter                        |
| `events_dropped_total`          | int64             | yes      | Ingestion counter                        |
| `dropped_by_type`               | map[string]int64  | no       | Per-type drop breakdown                  |
| `executor_launch_success_total` | int64             | yes      | Executor counter                         |
| `executor_launch_failure_total` | int64             | yes      | Executor counter                         |
| `executor_crash_total`          | int64             | yes      | Executor counter                         |
| `ipc_decode_errors_total`       | int64             | yes      | Executor counter                         |
| `lode_write_success_total`      | int64             | yes      | Storage counter                          |
| `lode_write_failure_total`      | int64             | yes      | Storage counter                          |
| `lode_write_retry_total`        | int64             | yes      | Storage counter (CAS retries, see Write Retry) |
| `artifact_index_write_failure_total` | int64 | yes | Storage counter: commit index entries not written (§Commit Index). A reader reads an absent field as 0 |
| `policy`                        | string            | yes      | Dimension: policy name                   |
| `executor`                      | string            | yes      | Dimension: executor identity             |
| `storage_backend`               | string            | yes      | Dimension: storage backend               |
| `run_id`                        | string            | yes      | Dimension: run identifier                |
| `job_id`                        | string            | no       | Dimension: job identifier                |
| `source`                        | string            | yes      | Partition key                            |
| `category`                      | string            | yes      | Partition key                            |
| `day`                           | string            | yes      | Partition key (YYYY-MM-DD)               |

---

## Policy-Independent Layout Invariants

Storage layout must remain consistent across policies so that:
- A strict policy run and a buffered policy run produce data in the
  **same partition layout**.
- Downstream consumers can query without knowing policy choice.

---

## Consistency Across Policies

"Consistency across policies" means:
- Identical partition keys.
- Identical event envelopes.
- Identical event ordering within a run.
- Explicit visibility if events were dropped (via policy observability).

---

## Lineage and Metadata

Lode must surface run metadata alongside stored events:
- `run_id`
- `job_id` (if known)
- `parent_run_id` (if applicable)
- `attempt` (if applicable)
- run outcome status

Deduplication is explicitly out of scope and left to downstream consumers.

---

## S3-Compatible Provider Support

The S3 storage backend supports S3-compatible providers
via custom endpoint and path-style addressing options.

- **Custom endpoint**: overrides the default AWS S3 endpoint URL.
- **Path-style addressing**: uses `endpoint/bucket/key` instead of `bucket.endpoint/key`.
  Required by most S3-compatible providers.

These are runtime configuration options passed via CLI flags (`--storage-endpoint`,
`--storage-s3-path-style`). They do not affect partition layout or record format.

---

## Listing Order and Cursors

Quarry's read side relies on the following Lode listing guarantees, which
Lode's [CONTRACT_READ_API.md](https://github.com/pithecene/lode/blob/main/docs/contracts/CONTRACT_READ_API.md) makes normative:

- Listings are sorted on every store: datasets by ID, partitions by path,
  manifests by (partition, ID). A reader must not assume store order and
  must not re-sort.
- `PartitionListOptions.Prefix` narrows a partition listing to a string
  prefix of the Hive path. Lode returns `ErrNotPartitioned` when a listing
  specifies a prefix for an unpartitioned dataset.
- `DatasetListOptions.StartAfter`, `PartitionListOptions.StartAfter`, and
  `ManifestListOptions.StartAfter` are exclusive cursors over the full
  sorted key (dataset ID, partition path, or `(partition, ID)`). `Limit`
  bounds the returned set, not the number of store calls: sorting and the
  cursor are applied after the matching prefix is enumerated, so paging a
  wide prefix re-enumerates it on every page. Narrow the prefix before
  paging.
- `Store.List` matches a string prefix on every backend (filesystem,
  memory, S3). Keys, prefixes, and S3 prefixes containing a backslash are
  `ErrInvalidPath` on every platform.
- Lode classifies a nil store factory and out-of-range `WithRetry*` options
  as `ErrInvalidArgument`. Quarry validates caller writer options before
  reading the dataset's head.

Quarry matches Lode errors on their sentinels with `errors.Is`, never on
message text.

---

## Writer Settings

Every Quarry writer of a dataset opens it with the same settings: the Hive
layout over the required partition keys in the recommended order, the JSONL
codec, the dataset's compressor and checksum, and Lode's default path names.

- A writer takes the compressor and checksum that the dataset's head records,
  so a dataset keeps the settings it was created with. The head may be
  published or staged by an interrupted first commit, and Lode's
  `WithRecordedComponents` resolves either. A dataset without a head is
  created with zstd and SHA-256.
- A writer opened before the dataset had a head keeps zstd and SHA-256. If it
  loses the first commit to a writer with other components, each of its own
  commits fails with `ErrSettingsMismatch` until the caller opens it again,
  which takes the head's components. The winning writer continues to commit.
- A caller of `OpenDataset` cannot set the layout, compressor, or checksum:
  a `lode.ComponentOption` fails with `ErrInvalidArgument` before Quarry reads
  the dataset, and Quarry applies its own components after every caller
  option, so no option changes them.
- A head that records a compressor or checksum other than Lode's bundled
  ones refuses the writer with `ErrSettingsMismatch`.
- Every read of a dataset's data object decompresses it with the compressor
  that its manifest records and, when the manifest records a checksum,
  verifies the stored bytes at the end of the object. A mismatch fails the
  read with Lode's `ErrChecksumMismatch`.

- Lode writes dataset manifests in format 1.3.0 (`index-first-v1`) and records
  the ordered partition keys, publication protocol, and path layout. Quarry
  bounds concurrent store reads per Lode root handle with `WithMaxConcurrency`.
  On open, Lode compares a writer's settings with the dataset's persisted
  settings and returns `ErrSettingsMismatch` before the writer can write with
  different settings.
- Opening a writer reads the dataset's head, so constructing a client
  performs storage reads and takes a context.
- Readers open read-only views with the writers' Hive layout, passed with
  Lode's `WithLayout`. A view therefore reads manifests only from the
  segments directory, and opening it reports `ErrSettingsMismatch` for a
  dataset that records another layout. A view of a dataset without
  snapshots reports `ErrNotFound`, which Quarry's readers return as an
  empty result.
- Retention (`Expire`, `Sweep`) is available only on writer handles, so
  `quarry prune` opens a writer with the settings above.
- Quarry reads and extends datasets with manifest formats 1.0.0 and 1.1.0
  in place under the default path names.
- A dataset written before v0.12.0 has manifests in format 1.0.0, which
  record no settings, and opens under the default path names. No migration is
  required. Lode v0.10.0, which Quarry v0.13.7 uses, and Lode v0.11.0 read
  and extend datasets that Lode v0.12.0 has written, and Lode v0.11.0 also
  expires and sweeps them.
- Lode v0.17.1 and earlier reject a format 1.2.0 manifest, so Quarry v0.18.0
  and earlier cannot read a snapshot that a later release wrote. A rollback
  across that boundary must restore the dataset as it was before the first
  format 1.2.0 snapshot commit. A run record that `index rebuild` backfills is
  no snapshot commit.
- Quarry v0.20.4 and earlier do not support format 1.3.0 or its index-first
  publication protocol, and an operator cannot rely on an older release to
  refuse a format 1.3.0 dataset. Older processes pose two different risks:
  - An older Quarry writer can append a commit without partition references.
    On a dataset that holds Lode's index marker (`index-complete.json`), such
    a commit makes Lode's reads with `RequireComplete` fail with
    `ErrIndexIncomplete`, makes `IndexComplete` report false, and makes
    Lode's writers refuse further commits with `ErrSettingsMismatch` (Lode
    `CONTRACT_LAYOUT.md`).
  - An older maintenance process, such as an older `quarry prune` or an
    expiry or sweep job built on an older Lode, expires or sweeps a dataset
    whose partition references and index marker it does not know. No release
    supports that combination.
- Every older process that can mutate the dataset MUST be stopped and kept
  from it before the earlier of two events: the first format 1.3.0 snapshot
  commit, which an upgraded writer makes on its first write even before any
  migration, and the start of Lode's `maintain.MigrateIndexFirst` in place.
  Those processes are Quarry writers, `quarry prune`, and every expiry or
  sweep job built on an older Lode. Where that cannot be guaranteed, the old
  dataset stays untouched, and upgraded clients cut over to a new dataset
  that the older processes cannot reach. A run record that names an older Quarry
  version does not show that no older process is still running.
- `maintain.MigrateIndexFirst(ctx, factory, id, maintain.WithDryRun())`
  previews the migration and writes nothing. After the migration,
  `inspect.VerifyDataset` checks the dataset, and its report must be
  `Healthy()` with `IndexComplete` true. That check is structural: it reads
  manifests, partition references, tombstones, and the index marker, and
  verifies no data object checksum.
- No downgrade across format 1.3.0 is supported. Returning to Quarry v0.20.4
  or earlier requires restoring the dataset to a point before the earlier of
  its first format 1.3.0 snapshot commit and the start of an in-place
  migration, or using a separate dataset that has crossed neither point.

---

## Run Record Namespace

Run start and end records ([CONTRACT_RUN.md](CONTRACT_RUN.md) §Run Records) are stored
outside Lode's partition tree, in a namespace Quarry owns inside the
dataset:

```
datasets/<dataset>/runs/<source>/<category>/<day>/<run_id>/start.json
datasets/<dataset>/runs/<source>/<category>/<day>/<run_id>/end.json
```

- Records are written with `Store.Put`, not `Dataset.Write`. They are not
  Lode records, have no manifest, and are scoped by `--storage-dataset`
  like everything else the run writes. `Store.Put` is create-only on every
  backend, so a record is never overwritten.
- Lode never reads or modifies this namespace: it lies outside
  `datasets/<dataset>/partitions/` and Lode's manifests and pointer.
- Path components are ordered `source/category/day/run_id`, matching the
  partition layout. A listing is narrowed by key prefix only for leading
  selectors: `source`, then `source` and `category`, then `source`,
  `category`, and `day`. A selector cannot skip an earlier one.
- `Store.List` guarantees no order and no continuation, so readers sort the
  matching start-record keys lexicographically and cut pages on them. The
  cursor is the last start-record key returned. Exactly one start record
  exists per run, so a page boundary is a run boundary.

### Key Encoding

The `dataset` component is the dataset ID exactly as Lode uses it in its
own `datasets/<dataset>/` directory, so records sit beside the dataset's
partitions. Every other path component (`source`, `category`, `day`,
`run_id`) is encoded with Lode's Hive value encoding (`url.PathEscape`),
never concatenated raw. A value such as `a/b` is stored as `a%2Fb`,
exactly as the partition tree stores it, so a record can neither escape
the namespace nor create an ambiguous prefix. One builder in
`quarry/lode` computes these keys.

The `run` command rejects, before anything is written, values that cannot form a safe
key, as a configuration error:

- `source`, `category`, `run_id`: empty, `.`, or `..` (Hive encoding
  leaves `.` and `..` unchanged), or a value with a `.` or `..` path
  segment (split on `/` or `\`). Sidecar file paths (§Sidecar File
  Inventory) still interpolate these values unencoded, so such a segment
  could place one run's files under another run's partition.
- The runtime builds sidecar file paths, and the key the SDK reports from
  `storage.put()`, from the raw values. For a value that Hive encoding changes
  (one containing `/`, `\`, `%`, a space, and so on), the sidecar file
  path therefore differs from the run's partition prefix. Run records and
  the partition tree always agree.
- Dataset ID: empty, `.`, `..`, or any value containing `/` or `\`. The
  dataset component is not encoded, so these would leave the dataset's
  directory or add path segments.

Fan-out child runs are checked the same way before they start, and so is
every embedding host: `runtime.NewRunOrchestrator` rejects an unsafe key
when storage is configured, and the record writer refuses one.

The start record's `partition` field uses the same encoding for the
partition prefix (`source=<enc>/category=<enc>/day=<enc>/run_id=<enc>/`),
so the run's Lode partitions are addressed from the record without
re-deriving keys.

---

## Sidecar File Inventory

Sidecar files written via `storage.put()` land at Hive-partitioned paths
under `files/`, bypassing the Dataset segment/manifest machinery. These files
are **not** tracked by Lode's `Manifest.Objects`. They are the caller's
responsibility.

Quarry tracks sidecar files in Lode snapshot `Metadata` under the
`sidecar_files` key. Each entry is a `SidecarFileRef`:

| Field          | Type   | Description                              |
|----------------|--------|------------------------------------------|
| `path`         | string | Sidecar path formed from the run key     |
| `filename`     | string | Flat filename (no path separators)       |
| `content_type` | string | MIME content type                        |
| `size`         | int64  | File size in bytes                       |

### Flush Semantics

- File refs accumulate in the client as files are written via `PutFile`.
- Refs are flushed into snapshot `Metadata` on `WriteEvents` calls only,
  which are consumer-facing commit boundaries. The end record names a file
  written after the last of them.
- Chunk writes (`WriteChunks`) do **not** flush file refs, because chunk
  snapshots are intermediate and not inspected by downstream consumers.
- On successful write, pending refs are drained. On write failure, pending
  refs are preserved for the next successful write.

### Consumer Access

Downstream consumers enumerate sidecar files via:

```
snapshot.Manifest.Metadata["sidecar_files"]
```

A run's end record ([CONTRACT_RUN.md](CONTRACT_RUN.md) §End Record) names every sidecar file
the run wrote. File refs may also be spread across multiple snapshots within
a run. To reconstruct the inventory of a run whose end record names none,
union `sidecar_files` from all snapshots for the run.

Quarry collapses consecutive slashes in a sidecar prefix when addressing
the stored object. Inventory paths preserve the original prefix.

---

## Run Retention

Retention removes whole runs, chosen by their state and age. Quarry
chooses the runs, because only Quarry knows a run's outcome. Lode's
`Dataset.Expire` removes their snapshots (Lode [CONTRACT_RETENTION.md](https://github.com/pithecene/lode/blob/main/docs/contracts/CONTRACT_RETENTION.md)), and
Quarry deletes the objects it owns. The `quarry/retention` package
implements it, and `quarry prune` ([CONTRACT_CLI.md](CONTRACT_CLI.md) §prune) exposes it.

### Selection

- Runs are found from their start records ([CONTRACT_RUN.md](CONTRACT_RUN.md) §Reading Run
  Records), under the leading selectors `source`, `category`, and `day`,
  or one run named by all three and its run ID. A run without a start
  record is not found, so `quarry index rebuild` must index older runs
  first.
- A run's state is the state that `list runs` reports: `succeeded`,
  `failed`, or `unterminated`. The policy gives each state an age at
  which its runs are removed. The prune keeps every run in a state without an age.
- A terminated run's age is measured from its end record's `ended_at`.
  An unterminated run's age is measured from the later of its start
  record's `started_at` and the instant its most recent snapshot began
  (read from the snapshot ID), so a run that started long ago and is
  still writing is not selected. A start record that states `deadline_at`
  dates the run from its deadline in place of `started_at`, since the
  runtime may write until then ([CONTRACT_RUN.md](CONTRACT_RUN.md) §Run Deadline). A backfilled start record has no
  `started_at`, so the end of its partition day stands in.
- A commit to an artifact Volume is a write of the run, so its snapshot
  counts among the most recent snapshots. The prune lists the names under
  the run's `volumes/` prefix and reads each Volume's head through Lode's
  `volume.Head`. That call needs no total length, so the Volume of an
  artifact whose event never arrived is dated too. A pending commit dates the
  Volume as a completed one does. A Volume with no commit, as one that
  holds only staged ranges, and a removed Volume date no write.
  The prune reads the heads again after it previews the removal of the
  run's Volumes. A head that moved, or a Volume that gained its first
  commit, keeps the run, because the age did not judge that write.
- A Volume whose head Lode cannot tell, because its pointer is absent
  beside its manifests, has no instant for its last write. The prune
  keeps the run, deletes nothing of it, and the report gives the reason.
  A name under `volumes/` that is no artifact ID keeps the run likewise.
- The minimum age protects a live run before its first commit, because a
  live run's age never exceeds its duration.
- An unterminated run cannot be told apart from a live one, so its age
  must be at least 24 hours and must exceed the longest run. A
  terminated run is final ([CONTRACT_RUN.md](CONTRACT_RUN.md) §Run Finalization), so any age,
  including zero, is safe.
- A start-record key that the write path could not have produced
  (including a day that is not `YYYY-MM-DD`), and a
  start record whose fields do not describe the key it is stored at, are
  reported and never acted on. A record therefore cannot direct deletion
  at another run.

### Order of Operations (per Run)

1. Preview the expiry of the run's partition prefix (the start record's
   `partition`) as a dry run. If the run holds the dataset's head, has a
   snapshot with files outside its partition, or the head is uncommitted
   or absent, the prune keeps the run, deletes nothing of it, and the report
   gives the reason. Lode never expires the head, so the run that
   committed most recently is removed only by a later prune.

   Then read the run's snapshots (§Run Contents). Expiry finds snapshots
   through the partition index, so when the preview lacks one of them, the
   prune keeps the run with its snapshots, records, sidecar files, and
   Volumes, and the report gives the reason. A snapshot that committed after
   the preview needs only a later prune, so a kept run is first pruned again.
   For a lasting gap, two cases differ:
   - Where the snapshot's data objects remain, a prune with a sweep past its
     grace period restores the index, and the next prune removes the run.
     Quarry runs the sweep after its runs, so the same prune does not.
   - Where they are gone, a sweep has nothing to reindex. Lode's
     `Dataset.Expire` with the snapshot's ID and no `Partition` retires it,
     since a partition selects only through the missing index. Without a
     partition, Lode no longer checks for objects of other runs, so the operator
     expires only a snapshot whose canonical manifest names objects of this run
     alone, and records first any sidecar inventory that the manifest holds,
     which a run without an end record may name nowhere else. Once the ID is
     in the report's `Expired`, the next prune removes the run. Lode keeps
     the dataset head: when the report's `RetainedHead` is that ID, the
     operator waits for another commit and expires it again, until the ID is in
     `Expired`.

   Then preview the removal of the run's artifact Volumes. The prune
   lists the names under the run's `volumes/` prefix and calls Lode's
   `volume.Remove` for each against a sandbox store. The sandbox reads
   the real store and keeps every write in memory, so Lode's own code
   runs and the real store is unchanged. Three things keep the run, and
   nothing of it is deleted: a name that is no artifact ID, an object
   stored at an artifact ID itself rather than in its directory, and a
   Volume with a commit in flight. The preview records the head pointer swap that Lode makes,
   and step 5 allows only that swap. A dry run reports what the preview
   found.
2. Gather the run's sidecar files and their `.meta.json` companions
   (§Sidecar File Inventory): every path that the run's snapshots
   record, and, when Hive encoding leaves the run's source, category, day, and
   run ID unchanged, every direct child of its sidecar prefix. A path
   more than one level down can belong to a run whose ID continues the prefix, such as
   `r/files/x` beneath run `r`, so it is never listed. Without that
   condition, a direct child could also belong to another run, so the
   prefix is not listed. The end record names the files of such a run, and
   the prune uses it only while the run has committed snapshots: without them, an
   interrupted prune may have removed a file whose place another run's file
   has taken since, so its files stay and are reported. A file that no source
   names remains. A path that a snapshot records outside the run's sidecar prefix is reported
   and left in place. A recorded inventory in any other form, or an end
   record that names a path outside the prefix, names files
   that cannot be found, so the prune keeps the run, deletes nothing of it,
   and the report gives the reason. The paths are gathered first because
   the recorded ones are in the manifests that step 3 deletes.
3. Expire the snapshots that the preview selected with `Dataset.Expire`,
   naming their IDs and the partition prefix, and then read the run's
   snapshots again (§Run Contents). A snapshot that committed after the preview was not judged by
   it, so it is never expired. If one remains, the prune keeps the run with its
   sidecar files and records. A run with no snapshot in the preview (one
   that committed nothing) has nothing to expire, and Lode requires no
   head for a dataset without snapshots, so such a run loses only its
   sidecar files and records.
4. Delete the gathered sidecar objects.
5. Remove the previewed Volumes with `volume.Remove`, so the Volume of an
   artifact whose event never arrived goes too. A Volume removed already
   changes nothing in the preview and is skipped. Each removal allows only
   the swap its preview recorded, and the store compares the head
   atomically. A Volume that committed since the preview therefore fails
   its removal and keeps the run's records. Then list the names again. A
   name the preview did not list belongs to a Volume opened since, so the
   prune keeps the run's records, and the next prune removes it.
   The prune then deletes the run's commit index entries (§Commit Index).
   Without an entry, a reader finds the commit record by reading the
   partition, so deleting the entries never changes what a reader returns. A prune that stops before this deletion leaves
   entries, and the next prune deletes them.
6. Delete the start record, and then the end record. A run without a
   start record is never listed, and an end record without one is
   ignored by readers.

An end record without a start record names no run: an earlier prune
stopped between the two deletions, or the run's start record was never
persisted. Every prune deletes such end records under its selectors, and
the report counts them.

Each step is idempotent, and a run is listed until step 6. A prune that is
interrupted, or that fails with a store error, is therefore completed by
the next prune that selects the run, with one exception: if it stops
after step 3 for a run whose key Hive encoding changes, the manifests are
gone and the end record is not used, so the files that remain stay. If step 3 is interrupted after Lode
deleted the run's last manifest, the next prune no longer finds the
snapshot's residual data, and `Dataset.Sweep` removes it.

### Sweep

When a grace period is given, a prune ends with `Dataset.Sweep` over the
whole dataset, whatever the selectors. It completes interrupted expiries
and removes the data of writes that never committed, such as the last
batch of a killed run, once that data is older than the grace period.
The grace period must exceed the longest single write. The sweep never removes
data that a manifest describes.

`Dataset.Sweep` never reads the artifact namespace, so the prune then
lists `artifacts/<dataset>/`. It removes every Volume of a run that has
no start record, once the end of the run key's day is older than the
grace period. Such a Volume belongs to a run whose records an earlier
prune removed, or was opened after a prune's final listing. A run's day
is its start's day, and the grace period exceeds the longest run, so the
Volume of a live run is never removed. Each Volume is previewed and
removed as step 5 removes it. A Volume with a commit in flight, or one
that commits meanwhile, is left for the next sweep, and a dry run does
not count it. A Volume removed already is not counted. The sweep also deletes the commit
index entries of such a run. A key whose run
key or artifact ID the write path could not have produced is reported
and never acted on. The report counts the Volumes removed and the
entries deleted.

### Concurrency

A prune can run while runs are written to the dataset. A run that the
policy selects is presumed final: a terminated run is final by
[CONTRACT_RUN.md](CONTRACT_RUN.md) §Run Finalization, and an unterminated run has written
nothing for at least its age. If such a run nevertheless commits during
the prune, step 3 keeps its new snapshot and the run's records remain.
Only a commit after that final listing goes undetected. Step 5 removes
only the Volume heads that its preview judged, so a Volume commit during
the prune keeps the run's records. A Volume opened after step 5's final
listing goes undetected, and the sweep removes it. A prune does not coordinate with readers of the run.

