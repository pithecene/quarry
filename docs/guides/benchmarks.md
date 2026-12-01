# Benchmarks

Quarry includes a Go benchmark suite covering all three ingestion policy
implementations. Benchmarks live in [`quarry/policy/benchmark_test.go`](../../quarry/policy/benchmark_test.go) and
exercise the hot path: event ingestion, flush cycles, concurrent
access, and slow-sink behavior.

## Running

```bash
# Full suite (may take several minutes for slow-sink benchmarks)
cd quarry && go test ./policy/... -bench=. -benchmem -count=1

# Strict policy only
go test ./policy/... -bench=BenchmarkStrictPolicy -benchmem

# Buffered policy only
go test ./policy/... -bench=BenchmarkBufferedPolicy -benchmem

# Streaming policy (use -benchtime=100x for fast iteration)
go test ./policy/... -bench=BenchmarkStreamingPolicy -benchmem -benchtime=100x
```

## Historical Results

These results predate the current policies and have not been measured again. Do not
take them as the current performance.

**Environment:** AMD Ryzen 9 5900XT (16-core), linux/amd64, Go 1.24

### Strict Policy

Synchronous, unbuffered writes. Every event hits the sink immediately.

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| IngestEvent | 19.31 | 8 | 1 |
| ConcurrentIngest (1 goroutine) | 19.22 | 8 | 1 |
| ConcurrentIngest (4 goroutines) | 26.14 | 8 | 1 |
| ConcurrentIngest (8 goroutines) | 28.23 | 8 | 1 |
| SlowSink (10us delay) | 1,051,050 | 8 | 1 |
| SlowSink (100us delay) | 1,054,886 | 8 | 1 |
| SlowSink (1ms delay) | 1,056,466 | 8 | 1 |

**Key findings:**
- Atomic stats counters eliminate lock contention: 1 -> 4 -> 8 goroutines
  scales from 19ns to 28ns (1.47x).
- Sink latency dominates: 1ms delay -> ~1ms/op regardless of other overhead.
- 1 allocation per call (the `[]*EventEnvelope` batch-of-1 wrapper).

### Buffered Policy

Bounded buffer with drop rules and batch flushes.

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| IngestThenFlush (batch=10) | 2,879 | 5,598 | 41 |
| IngestThenFlush (batch=100) | 26,247 | 48,138 | 401 |
| IngestThenFlush (batch=1000) | 303,871 | 486,990 | 4,745 |
| DropPressure | 25.30 | 0 | 0 |
| ConcurrentIngest | 87.04 | 44 | 0 |

**Key findings:**
- Drop pressure path (droppable events hitting full buffer) costs only 25ns
  with zero allocations.
- Flush cost scales linearly with batch size (~288ns/event at batch=10,
  ~304ns/event at batch=1000).

### Streaming Policy

Continuous persistence with bounded buffer, batched writes, and backpressure.

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| IngestEvent | 13.20 | 0 | 0 |
| CountTriggerFlush (count=10) | 399.2 | 635 | 4 |
| CountTriggerFlush (count=50) | 532.5 | 543 | 4 |
| CountTriggerFlush (count=100) | 352.8 | 531 | 4 |
| CountTriggerFlush (count=500) | 369.9 | 520 | 4 |
| ConcurrentIngest | 224.6 | 176 | 1 |
| SlowSink (100us delay) | 21,307 | 24 | 0 |
| SlowSink (1ms delay) | 21,033 | 24 | 0 |
| FlushUnderLoad | 1,253 | 46 | 0 |

**Key findings:**
- Ingestion is ~13ns/event (fastest of all policies), because it appends to a
  pre-allocated buffer with no sync write.
- Buffer swap strategy decouples ingestion from sink latency: with a 1ms
  sink delay, streaming achieves ~21us/op vs strict's ~1ms/op (50x faster).
- Flush cost is dominated by the buffer swap + write, not the count threshold.
- Concurrent ingestion (224ns) is higher than strict (28ns) due to mutex
  contention on the shared buffer. This is inherent to batched buffering.

## What the Benchmarks Measure

| Benchmark | What it tests |
|---|---|
| `IngestEvent` | Hot-path event ingestion (no flush) |
| `ConcurrentIngest` | Multi-goroutine contention on ingestion |
| `SlowSink` | Sink latency impact on throughput |
| `IngestThenFlush` | Full ingest + flush cycle at various batch sizes |
| `DropPressure` | Droppable event ingestion when buffer is full |
| `CountTriggerFlush` | Ingestion that triggers count-based flushes |
| `FlushUnderLoad` | Flush behavior during concurrent ingestion |

All benchmarks use a no-op or configurable-delay sink to isolate policy
overhead from I/O. Real-world performance will be dominated by sink
latency (network/disk), not policy overhead.

## Run Listing: Records vs Partitions

Store work to find runs and their states, measured by
`TestMeasure_ListRunsVsPartitionEnumeration` in `quarry/reader`:

```
cd quarry && go test ./reader -run Measure -v
```

The benchmark writes 200 runs over 10 days, each through the real write path (two to
four event batches, a chunk batch, and a metrics record), a quarter of
them without an end record:

| Method | `List` calls | Keys listed | Objects read | Result |
|---|---|---|---|---|
| Run records, one page of 50 | 1 | 350 | 100 | 50 runs with state and outcome |
| Run records, all runs | 1 | 350 | 400 | 200 runs with state and outcome |
| Partition enumeration, all runs | 1 | 2,200 | 0 | 200 runs, terminal event present or not |

Run records list two keys per finished run and one per unterminated run,
regardless of what the run wrote. The partition tree lists a data object and a
manifest per batch per event type, so its size grows with every flush a
run makes. The runs here flush only a few times, and runs that flush on
an interval grow it further. On S3, the number of keys listed bounds the number of
`ListObjectsV2` requests (at most 1,000 keys each). Records also give the
outcome, which the partition tree cannot: it shows only whether a
terminal event was written. A page of records reads only the records of
the runs it returns.

## Prune Dry Run on a Large Dataset

A regression baseline for prune, measured once on 2026-11-27 against a
dataset on Cloudflare R2 with 44,917 keys, 14,834 snapshots and 119 runs.
The command was `quarry prune <storage flags> --dry-run --failed-days 0`,
which selected 32 runs. No test reproduces it, because it needs a bucket of that size.

| Quarry | Lode | Wall time | Peak memory | Result |
|---|---|---|---|---|
| v0.20.2 | v0.18.5 | no report after 13 h 50 min | not measured | none |
| v0.20.3 | v0.18.6 | 989 s | not measured | 32 runs selected |
| quarry#492 | the code of v0.18.7 | 815 s | 107 MiB | the same per-run results |

The last row measured quarry#492 on the Lode changes that v0.18.7 ships. A
second run of that code used a store that refuses and logs every write. It
took 782 s, made 17,603 `Get`, 325 `List` and 32 `Exists` calls at the store
interface, logged no write attempt, and reported the same per-run results.

Every count here is a call at the store interface, not a request to R2. A
`List` of 14,833 keys takes at least 15 `ListObjectsV2` requests.

Where the 815 s went:

| Phase | Store calls | Time |
|---|---|---|
| Listing the dataset's keys | 1 `List` of 44,917 keys | 30 s |
| Loading every manifest, 128 ahead | 14,834 `Get` | about 30 s |
| Listing manifest keys again for each later run | 31 `List` of 14,833 keys | 265 s |
| Reading tombstones | 685 | 103 s |
| Loading manifests of the selected runs | 542 `Get` | 87 s |
| Reading the head pointer | 321 | 49 s |
| Listing each run's partition manifests | 63 `List` | 11 s |
| Artifacts, sidecar files, partitions and run records | the remainder | about 167 s |
| Outside store calls, not broken down | none | about 73 s |

The per-run phase is serial. Its largest cost, the repeated listing of every
manifest key, comes from how Lode discovers committed snapshots, and Quarry
cannot remove it. A change that raises the wall time or the store calls of
the same command on a dataset of this size is a regression.

## Prune Request Budget on Index-Complete Datasets

The tests in [`quarry/retention/budget_test.go`](../../quarry/retention/budget_test.go)
measure the store calls of a prune dry run, phase by phase, on runs that the
real write path writes into an in-memory store, with Lode v0.19.0. Each run
writes one event, so one snapshot, and one sidecar file. Two workloads differ
in their artifact Volumes: in the eligible-run fixture every run writes one
Volume; in the located-run fixture, which the sweep test also uses, only the
target run writes one, and the unrelated runs and the run that holds the
head write none. Each dataset takes three forms:

- **modern**: index-complete, as the current writer leaves it.
- **migrated**: rewritten as a format 1.2.0 writer left it, with a
  partition manifest copy in place of each reference, then upgraded by
  `maintain.MigrateIndexFirst`, which keeps every copy.
- **unmigrated**: the same legacy form left as it is, as a control for the
  fallback path.

A test-only meter wraps the store and attributes each call to the prune
function on its stack. Lode loads prefetched manifests on goroutines of its
own; such a call takes the phase of the last call that the prune itself made,
and the tables report those calls as inherited. The figures are logical calls
at the store interface. Transport attempts do not apply to the memory store,
which makes none, so this measures neither retries nor actual
`ListObjectsV2` requests; a page is simulated as 1,000 listed keys. Neither
S3 nor the consumer's dataset was measured, and `task test:s3` was not run.

The tests hold the dry runs to zero `Put`, `Delete`, and `CompareAndSwap`
calls and to unchanged stored bytes, and every form to the same decision for
each run.

Store calls of a dry run on the modern and the migrated forms of this
fixture, in which each due run has one snapshot and one Volume:

| Phase | Each prune | Each examined run | Each due run |
|---|---|---|---|
| Opening the dataset | 2 `Get` | | |
| Listing run keys | 1 `List` of every run record under the selector | | |
| Reading run records | | 2 `Get` (start and end record) | |
| Expiry preview | | | 1 `List` of the run's partition, 4 `Get`, 1 `Exists` |
| Inventory | | | 1 `List` of the run's partition, 2 `Get`, 1 `Exists` |
| Listing the run's Volumes | | | 1 `List` |
| Previewing each Volume's removal | | | 1 `List` and 3 `Get` per Volume |
| Commit index entries | | | 1 `List` |
| Sidecar files | | | 1 `List`, 1 `Get` |

`TestPruneRequestBudget_EligibleRuns` holds every phase to exactly these
calls for 2, 4, and 8 due runs of 16 stored runs, which differ only in age.
For this fixture a whole-policy dry run of R runs, E of them due, therefore
takes 3 + 2R + 18E calls and a listing of 2R run-record keys. A due run with
no Volume still lists its Volume directory, and each further Volume adds 4
calls. Every call in these dry runs was made in turn, with a peak of 1
concurrent call. A run with several snapshots can load their manifests
concurrently through Lode's prefetch, which this fixture does not exercise.

A due unterminated run reads its Volume heads twice: once to date its last
write, and again after it previews the Volumes' removal (CONTRACT_LODE.md
§Selection). With one Volume each read is 1 `List` and 1 `Get`
(`TestPruneRequestBudget_UnterminatedRunReadsVolumeHeads`).

`TestPruneRequestBudget_FixedRunAcrossDatasetSizes` dry-runs one located run
beside 4 and then 16 unrelated runs under other selectors. On the modern and
the migrated forms, every phase makes the same calls and lists the same keys
at both sizes. Every listing stays within three places: the run records
under the run's selector, the run's partition, and the run's artifact
directory. The snapshot inventory is local to the run. Run-key discovery is
not: `pruner.keys` lists every run record under the selector, which names
the source, category, and day but not the run, so runs that share them add
keys even when one run is requested.

The unmigrated control lists the dataset in its inventory. `Inventory.first`
lists `datasets/quarry/` once and loads every manifest; then, for each later
due run, `Inventory.refresh` (`quarry/lode/inventory.go`) lists
`datasets/quarry/segments/` again and loads only the snapshots it does not
hold. The test requires exactly that: one listing of the dataset and E − 1
listings of the canonical manifest keys.

The sweep, when a prune requests it, lists `datasets/quarry/`,
`datasets/quarry/expired/`, and `artifacts/quarry/`, each once per prune
(`TestPruneRequestBudget_Sweep`). A dry run canceled after 40 calls returned
the context's error, made no mutating call, and reported the 3 runs examined,
the 3 due, and the 2 completed by then
(`TestPruneRequestBudget_CanceledRunKeepsCounts`).

On an index-complete dataset the dominant cost in these fixtures is the
serial per-run work: two record reads for every run examined, whether due or
not, and 18 calls for each due run. Which term dominates a real dataset
depends on its runs, snapshots, and Volumes, which these fixtures do not
measure for the consumer's dataset.

One candidate for a later change: read the run records of examined runs, a
bounded number at a time, ahead of the serial loop. A record read ahead can
be stale by the time the loop reaches its run, because writes may continue
during a prune (CONTRACT_LODE.md §Concurrency). For example, a run can
succeed with an `ended_at` at or before the prune's fixed `Now` and persist
its end record only between the read ahead and the loop; with a
succeeded-only policy of age zero, the current loop selects that run, while
the read ahead saw it as unterminated. Lode's `Put` is create-only, so a
run's start and end records do not change once written
(`quarry/lode/run_records.go`). A run whose end record the read ahead found
therefore keeps the age it measured at the fixed `Now`, and only such a run
may be ruled out on its read ahead. Every other run, including each one whose
end record was missing and each one that the read ahead finds due, is read
again with `FindRun` before its decision, as the loop reads it now.
Create-only writes prevent a change but not a deletion: another prune with a
shorter age can remove a run's records before the loop reaches it
(CONTRACT_LODE.md §Order of Operations). Today's loop skips such a run
without counting it as examined, so a ruled-out run must still be confirmed
present, by an `Exists` of its start record, before the report counts it,
unless the change states that no other prune runs concurrently. The read
ahead reduces calls made in turn, not calls in total: its reads are added to
the ones the loop still makes. A record read is one `Get`, and `FindRun`
reads the end record only when the start record exists
(`quarry/reader/runs.go`). For a run whose records stay present, today's loop
makes 2 serial `Get`; with the read ahead, a ruled-out run makes 1 serial
`Exists` and 3 calls in total, and a run read again makes 2 serial `Get` and
4 calls in total. The change would trade
added requests for less serial latency, and its review would weigh both. The
decisions, the key order of the
report, and every destructive step stay serial and unchanged: the expiry
preview, the inventory re-read after it, the Volume dry runs, and the head
and late-commit checks. A change of that kind needs its own authorization
and the same tests before and after.

`BenchmarkPruneDryRun` dry-runs a whole-policy prune of 200 runs, 20 of them
due, on each form, and reports each phase's calls and listed keys. The counts
do not depend on the machine; they were measured with
`go test -run '^$' -bench BenchmarkPruneDryRun -benchtime=5x ./retention`:

| Phase | Modern calls | Modern keys | Migrated calls | Migrated keys | Unmigrated calls | Unmigrated keys |
|---|---:|---:|---:|---:|---:|---:|
| Opening the dataset | 2 | 0 | 2 | 0 | 3 | 0 |
| Listing run keys | 1 | 400 | 1 | 400 | 1 | 400 |
| Reading run records | 400 | 0 | 400 | 0 | 400 | 0 |
| Expiry preview | 120 | 80 | 120 | 100 | 120 | 80 |
| Inventory | 80 | 80 | 80 | 100 | 263 | 5,277 |
| Artifact Volume preview | 100 | 120 | 100 | 120 | 100 | 120 |
| Commit index entries | 20 | 0 | 20 | 0 | 20 | 0 |
| Sidecar files | 40 | 40 | 40 | 40 | 40 | 40 |
| **Total** | **763** | | **763** | | **947** | |

The modern and migrated totals equal 3 + 2R + 18E for R = 200 and E = 20.
The migrated form lists one more key for each due run's partition, in the
expiry preview and the inventory alike, because migration keeps the legacy
manifest copy beside the reference.

## `stats metrics` Request Cost

The `stats metrics` command returns one record: the metrics of the run that
ended last, not an aggregate of runs (CONTRACT_CLI.md §`stats metrics`).
`QueryLatestMetrics` (`quarry/lode/metrics_query.go`) answers it in order.
First, `endedRuns` lists the run-record namespace, or one source's part of
it, and keeps each run with both a start and an end record. Next,
`readEndMetrics` reads each kept end record, 16 at a time. Last, unless the
caller named a run whose end record answered, it calls `ds.Snapshots()`. That
call loads every snapshot manifest of the dataset. The query keeps the
manifests whose paths hold `event_type=metrics` and match the filters. It
reads the data of each one that committed no more than `clockStep` (one hour)
before the latest end read so far.

The tests in
[`quarry/lode/metrics_cost_test.go`](../../quarry/lode/metrics_cost_test.go)
write runs through the real write path into an in-memory store, with Lode
v0.19.0. Every figure here is synthetic: a test-only meter counts logical
calls at the store interface, by class of key (run record, snapshot manifest,
data object, dataset metadata), with listed keys and bytes read. It simulates
pages of 1,000 listed keys. This change measured neither S3 nor the
consumer's dataset.

### Semantics the tests hold

`TestQueryLatestMetrics_Semantics` states each expected result as
`<run_id>@<ts>` rather than from a second run of the code. The contracts
settle every row except the ties, which record current behavior:

- **Ordering**: the latest instant wins, an end record's `ended_at` or a
  metrics record's `ts`, whatever the run's day or commit order.
- **Precedence**: a run's end record that holds metrics displaces every
  metrics record of the same run, even a later one (CONTRACT_LODE.md
  §Metrics Record Storage). A run-ID query answers with the end record's
  time. A backfilled end record with `metrics_persisted: true` and no
  metrics leaves the run's metrics record eligible (CONTRACT_RUN.md §End
  Record).
- **Ties, current behavior**: the contract names no winner of a tie. Of two
  end records at one instant, the greater run ID wins today. An end record
  beats another run's metrics record of its instant. Of two metrics records
  at one instant, the later snapshot in Lode's order wins.
- **Filters**: a source filter matches the escaped source exactly; a run
  filter matches whole run IDs; a filter that matches nothing returns
  `ErrNoMetricsFound`.
- **Missing records**: an end record without a start record names no run; a
  started run without an end record answers by its metrics record; run
  records without any snapshot still answer.
- **Invalid records**: an end record that is not JSON, and an end record
  with another run's metrics, each fail every query that reads them. A
  metrics record whose time does not parse fails each query that considers
  it for selection. The query parses `ts` only after it drops records that
  miss the filters and runs whose end record holds metrics. A query can
  therefore read such a record and still succeed, though not in these
  isolated fixtures. A filter that excludes a snapshot leaves its records
  unread.
- **Migrated dataset**: after `maintain.MigrateIndexFirst`, with
  `IndexComplete` reporting true, metrics records that no run record
  represents still answer.

`TestQueryLatestMetrics_ClockStep` holds the contract's one-hour boundary
with offsets of `time.Hour` and `time.Hour + time.Nanosecond`, independent of
`clockStep`. The query reads a metrics record that committed exactly one
hour before the latest end. It skips one that committed a nanosecond
earlier, even when its `ts` is later than that end.

`TestQueryLatestMetrics_UnreadableRecordFails` makes a read of an end record
or a data object fail. It also fails the manifest of an older metrics
snapshot while a healthy head opens the dataset, so the failure arrives as
the query enumerates snapshots. Each case requires the query to return the
failure rather than skip the record.

### Inconsistencies found, not fixed

- The comment above the `readEndMetrics` call says that a run's end record
  is its source and a metrics record counts only without one. The code marks
  a run as ended only when its end record holds metrics, as CONTRACT_RUN.md
  §End Record and CONTRACT_LODE.md §Metrics Record Storage require. The
  comment is stale; the code and the test follow the contracts. This change
  leaves production code, comments included, untouched.
- A run-ID query lists the whole run-record namespace. `endedRuns` narrows
  the listing by source only, so `--run-id` without `--source` lists every
  run's start and end record keys, although it reads one end record.
- The clock step bounds data reads, not manifest reads. Every query that
  reaches `ds.Snapshots()` loads every manifest of the dataset, including
  event snapshots that can never hold metrics.

### Request counts on the measured shape

The fixture `writeCostDataset` builds a fresh, index-complete dataset; it
does not migrate one. It writes R ended runs of source `m` with metrics, L
metrics records of source `h` that no run record represents, and U event
snapshots of one started run of source `u`. S = L + U counts the snapshots.
Every end lies more than a clock step after every metrics record's commit.

The formulas hold for this shape alone. A migrated dataset can add an
activation snapshot, and its ends need not follow its metrics commits by a
clock step. Its unscoped queries can then read metrics data.

`TestQueryLatestMetricsCost` holds each query on this shape to the counts in
the table. The meter wraps the store before the query opens the dataset, so
the table includes the head manifest `Get` of opening. It omits calls of
other classes, such as dataset metadata reads, and `Exists` calls:

| Query | Run-record `List` | Run-record keys listed | Run-record `Get` | Snapshot `List` | Manifest `Get` | Data `Get` |
|---|---:|---:|---:|---:|---:|---:|
| `--run-id` of a run with an end record | 1 | 2R + 1 | 1 | 0 | 1 | 0 |
| `--run-id` of a run with only a metrics record | 1 | 2R + 1 | 0 | 1 | S + 2 | 1 |
| `--source` of runs with end records | 1 | 2R | R | 1 | S + 1 | 0 |
| `--source` of metrics records only | 1 | 0 | 0 | 1 | S + 1 + L | L |
| unscoped | 1 | 2R + 1 | R | 1 | S + 1 | 0 |

Each ended run lists a start and an end record. The started run of source
`u` lists its start record alone, so a listing across sources returns
2R + 1 keys. Each data read loads its snapshot's manifest again through
`ds.Read`, so a metrics record that the query reads costs a second manifest
`Get` beside its data `Get`.

### What the counts show

On the measured shape, the unscoped query makes R end-record `Get` calls, 16
at a time. It also makes S + 1 manifest `Get` calls: the head, and one per
snapshot that `ds.Snapshots()` enumerates. Event size leaves the call counts
unchanged, because the query reads no event data object. The run-record
listing grows by two keys per ended run, at 1,000 keys a page.

Which term dominates depends on the dataset. Where event snapshots outnumber
ended runs, manifest reads dominate; where ended runs outnumber snapshots,
end-record reads dominate. Either way the cost grows with the dataset's
history, while the answer depends only on the runs that ended last. The
consumer reported that the unscoped query times out. This change measured
neither that dataset's counts nor the cause of the timeout.

`BenchmarkQueryLatestMetricsRequests` reports these counts per query for
R, L, and U of 16 and 256 and event sizes of 16 and 4,096 bytes:

```bash
cd quarry && go test -run '^$' -bench BenchmarkQueryLatestMetricsRequests -benchtime=1x ./lode
```

### Proposed approach with existing primitives

Not implemented here; a later change needs its own authorization and the same
tests before and after. The proposal stays within Lode's public API.
CONTRACT_LODE.md §Storage Layout gives Quarry its sidecar `files/` keys under
`partitions/`, and requires Quarry to discover Lode's snapshots and partition
references through Lode's API alone.

Quarry's Hive layout keys partitions as
`source/category/day/run_id/event_type`, so `event_type` is the last key and
no single `event_type=metrics` prefix exists. A query could first call
`IndexComplete`. When it reports true, `ListPartitions` returns the partition
paths. Under `--source`, its `Prefix` is `source=<Hive-escaped source>/`
(CONTRACT_LODE.md §Key Encoding), delimited so that `source=a` misses
`source=ab`. The query keeps the paths that end in `event_type=metrics` and
calls `Manifests` on each with `RequireComplete`. Those calls check each
snapshot's commit and ownership. They yield `ErrIndexIncomplete` if an older
writer appended an unindexed head in the meantime. On that error, or when
`IndexComplete` reports false, the query keeps `ds.Snapshots()`.

The request budget has separate terms. Without a prefix, `ListPartitions`
lists the whole `datasets/<id>/` prefix: canonical manifests, references,
data objects, legacy manifest copies, and run records. With a prefix, it
lists that source's partition keys alone. A listing takes at least max(1, ⌈K / 1,000⌉)
requests for the K keys of the chosen prefix, one even when the prefix is
empty. For example, 600 single-partition snapshots and 200 ended runs list at
least 2,200 keys unscoped, at least three pages; sidecar files add more. With a prefix,
`ListPartitions` also makes `Exists` calls that confirm a live reference for
each listed partition, probing references from the highest snapshot ID down.
A source with 1,000 event partitions and no metrics partitions costs 1,000
`Exists` calls when the highest-ID reference in each is live, one more for
each orphan reference with a higher ID than the live one, and no `Manifests`
call. Each
`Manifests` call adds its own liveness and completeness checks, one listing
of its partition, and one manifest `Get` per snapshot there. The proposal
pays only where these terms stay below S manifest `Get` calls.

Selective reads change one failure today's query has. If the manifest of an
older event-only snapshot cannot be read, `ds.Snapshots()` returns that error
before any filter. A selective query never loads that manifest, so it can
return metrics instead. That change stays unresolved; a later change must
decide it, and `TestQueryLatestMetrics_UnreadableRecordFails` covers only a
metrics snapshot's manifest.

The completeness argument rests on three facts. First, Quarry writes a
metrics record only into an `event_type=metrics` partition
(`toMetricsRecordMap`), so every snapshot that holds one belongs to such a
partition. Second, `RequireComplete` makes Lode refuse a partition listing
whose index it cannot vouch for (Lode's CONTRACT_LAYOUT.md §Hive Partition
Index Requirements). The argument rests on that guarantee, not on the
marker's presence. Third, the record fields stay authoritative, so a snapshot
that matches by path still passes `matchesMetricsRecord`.

Lode orders snapshots by creation time, then by snapshot ID:
`ds.Snapshots()` sorts by ID, then stable-sorts by `CreatedAt`. Of two
metrics records with one `ts` and one creation time, Quarry's backward
traversal therefore takes the greater snapshot ID. A proposal must sort the
metrics manifests by both keys, with a test of that tie, before any change
relies on it. End-record reads stay as they are; bounding them would need an
order over end records that no existing primitive provides.

### Selective discovery prototype

`selectiveLatestMetrics` in
[`quarry/lode/metrics_discovery_test.go`](../../quarry/lode/metrics_discovery_test.go)
is a test-only prototype of the proposed approach. It changes no production
code, persistent format, or Lode API, and adds no service. It reads end
records exactly as `QueryLatestMetrics` does. In place of `ds.Snapshots()` it
calls `IndexComplete`. When that reports true, it calls `ListPartitions`,
with `Prefix` `source=<escaped source>/` under `--source`. It then calls
`Manifests` with `RequireComplete` on each leaf partition that ends in
`event_type=metrics`, and under `--run-id` names that run. After the listings
it calls `IndexComplete` again. It sorts the loaded snapshots by `CreatedAt`,
then by ID, which is Lode's order, and applies the current selection rules.
It falls back to `ds.Snapshots()` in three cases: either `IndexComplete`
call reports false, or a `Manifests` call yields `ErrIndexIncomplete`.

#### Oracle agreement

The oracle, clock-step and unreadable-record checks of the current query take
the check as a parameter. Each oracle error now names its cause: a malformed
run record, a metrics time that does not parse, or an injected read failure.
`TestSelectiveMetrics_Oracle` runs the prototype through them, so its
expected results come from the current query's tests, not from the prototype.
On every oracle and clock-step fixture, the check also requires the
prototype's whole record to equal the current query's, field by field, or
its error text to match. Every row passes, with no mismatch. The
unreadable-record checks require the cause alone, the injected read
failure, because the two queries wrap it on different paths: an older
metrics manifest fails the current query under `quarry/snapshots` and the
prototype under `quarry/partitions/<partition>`.

The rows cover modern-only histories with and without event snapshots, and
mixed histories. They cover historical metrics records with no start or end
record, a migrated index-complete dataset, ties, filters, invalid records,
and the one-hour boundary. Further tests cover what the rows cannot:

- `TestSelectiveMetrics_SnapshotOrder` sorts three snapshots with chosen
  IDs: a pair with one creation time, given in descending ID order, and an
  earlier one with the greatest ID, given last. It requires the earlier
  snapshot first and then the pair by ascending ID, so neither key alone
  gives the order.
- `TestSelectiveMetrics_SnapshotIDTie` gives two metrics snapshots one `ts`
  and one `CreatedAt`, by rewriting their manifests before a migration, on
  the migrated and the unmigrated layout. Both queries must take the greater
  snapshot ID. Lode takes IDs from the wall clock and offers no clock to
  inject (Lode CONTRACT_CORE.md §Snapshot ID), so the test takes the expected
  winner from the IDs Lode generated. While the clock runs forward, the
  partitions sort opposite to the IDs (`run_id=a2` before `run_id=z1`).
- `TestSelectiveMetrics_ModernOnlyDiscovery` requires a modern-only history
  with event snapshots to list its partitions, find no metrics partition,
  load no manifest beyond the head, and answer by its end records.
- `TestSelectiveMetrics_IncompleteIndexFallback` holds the prototype to the
  oracle and to the current query's records on an unmigrated format 1.2.0
  dataset, where `IndexComplete` reports false, and requires the complete
  scan.
- `TestSelectiveMetrics_MissingPartitionCopy` removes the partition copy of
  the winning metrics snapshot of an unmigrated dataset and keeps its
  canonical manifest. A partition-filtered `Manifests` without
  `RequireComplete` then yields nothing for that partition, and with it
  yields `ErrIndexIncomplete`. The prototype falls back to the complete scan
  and answers with that snapshot. This is why an incomplete index needs the
  complete scan.

Neither query uses a snapshot ID as commit order or reads a head as a change
detector. Both compare `CreatedAt` with an end's time. The ID only breaks a
tie of `CreatedAt`, as Lode's own `Snapshots` order does.

#### Error semantics: a proposed change for the owner's decision

The prototype implements the selective behavior. A manifest that neither
opening the dataset nor partition discovery loads is never read, so an
unreadable one does not fail the query. Every manifest the prototype loads
is validated and fails the query when it cannot be read. A metrics query is
therefore no longer an incidental integrity audit of the whole dataset.

Two kinds of manifest outside the metrics partitions are still loaded.
Opening a view reads the head manifest (Lode CONTRACT_READ_API.md §Opening a
View). An unscoped `ListPartitions` loads each canonical-only manifest, one
with no partition entry, to find its partitions (§`ListPartitions`). A
migration's activation snapshot is one, and so is a legacy snapshot that an
older writer left unindexed. A source-filtered listing loads neither.

`TestSelectiveMetrics_UnreadableManifests` holds each case against the
current query:

| Unreadable manifest | Layout | Current query | Prototype |
|---|---|---|---|
| an older event snapshot of another run | index-complete | fails | answers, unscoped and by source |
| the same | unmigrated | fails | fails (complete scan) |
| the head | both | fails | fails (opening reads it) |
| the migration's activation snapshot, not the head | migrated | fails | fails unscoped; answers by source |
| a metrics manifest whose data the clock step skips | both | fails, no data read | fails, no data read |

`checkUnreadableRecordFails` adds an older metrics manifest, a metrics data
object, and an end record: each fails both queries.

One case concerns data, not a manifest. Today's query matches the metrics
predicate and each filter's predicate against any of a snapshot's objects,
not the same one. A snapshot holding a metrics record of source a, run h1,
and another record of source b, or of run h2, is therefore read by a query
of source b, or of run h2, which then drops its records. The prototype
requires both predicates on one metrics partition, finds none, and skips the
snapshot. `TestSelectiveMetrics_MixedSnapshot` holds both cases: the answers
equal, the saved read counted call by call, and an unreadable data object of
that snapshot failing the current query alone. This change did not
establish whether any Quarry writer produces such a snapshot.

This is a semantic change. Production adopts it only on the owner's
decision, with these tests.

#### Concurrent publication

Lode's guarantees at v0.19.0:

- A commit stages its partition references (format 1.3.0), advances
  `latest` with `CompareAndSwap`, and then persists its canonical manifest.
  It is complete once the canonical manifest is persisted, and from then on
  partition-filtered `Manifests` returns it (Lode CONTRACT_CORE.md §Head
  Pointer). A format 1.3.0 snapshot whose commit completed before a listing
  began therefore has its references in that listing.
- A pre-1.3.0 commit wrote its partition copies after the canonical manifest.
  If an unstopped pre-1.3.0 writer appends to a dataset that holds
  `index-complete.json`, `IndexComplete` must return false and
  `RequireComplete` listings must return `ErrIndexIncomplete`. Modern
  writers then reject further appends (Lode CONTRACT_LAYOUT.md §Hive
  Partition Index Requirements).
- On an index-complete dataset, a partition-filtered `Manifests` is complete
  for all committed history. A manifest that disappears between its listing
  and its load is skipped (Lode CONTRACT_READ_API.md §`Manifests`).
- `(Partition, ID)` order is not commit order (Lode CONTRACT_READ_API.md
  §Cursors vs Commit Order).

Lode gives no atomic view across successive listings: `ListPartitions` is one
store `List`, and each `Manifests` call makes its own. Round one of review
found a gap in the first prototype. Say an older writer's unindexed append
completed after the first `IndexComplete` and before a source-filtered
`ListPartitions`, and the source had no other metrics partition. Then no
`Manifests` call ran, nothing yielded `ErrIndexIncomplete`, and the query
missed a record committed before it listed. The prototype now calls
`IndexComplete` again after its listings. The append has left an unindexed
head, so that call reports false and the query falls back.

`TestSelectiveMetrics_ConcurrentUnindexedAppend` commits such an append from
a hook in the meter, just before `ListPartitions` lists:

| Query | Check after the listings | Result | Path |
|---|---|---|---|
| `--source b` | yes | the appended record | fallback at the check |
| `--source b` | no | an older end record: the append is missed | indexed |
| unscoped | yes | the appended record | `ErrIndexIncomplete` from `Manifests` in mid-query |

The guarantee concerns the candidate set, on a store whose `List`, `Get`
and `Exists` reflect completed writes, as S3's do. Every snapshot that holds
a metrics record matching the query's filters, and whose commit completed
before `ListPartitions` began, is a candidate; otherwise the query falls back
to the complete scan, whose candidates are those of today's query. The
selection rules then apply to the candidates unchanged: an end record that
holds metrics displaces its own run's metrics records, and the clock step
skips a snapshot committed more than an hour before the latest end. The
answer is not therefore the latest metrics committed. Three conditions lie
outside the guarantee:

- A snapshot committed during the query may or may not be a candidate. The
  current query's single `Snapshots` listing has the same bound.
- Retention expiry during the query has no guaranteed outcome. A manifest
  whose load observes its absence is skipped. A manifest loaded, possibly
  ahead of the caller by prefetch, and expired afterward is still yielded
  (Lode CONTRACT_READ_API.md §`Manifests`). Such a candidate fails the query
  with the read error when its data is read, as a snapshot expired between
  `Snapshots` and `Read` does today. When the clock step skips it, its data
  is never read and it cannot fail. Once its data is read, it can still be
  the answer.
- `maintain.MigrateIndexFirst` completing during the query can index a
  legacy append that a listing missed, so that the check after the listings
  reports true. CONTRACT_LAYOUT.md requires older writers to be stopped
  before a migration, so this needs an operator to break that rule.

#### Measured cost

Synthetic, in memory, Lode v0.19.0, the same fixtures and meter for both
queries, one query at a time with the queries' own internal concurrency (16
end reads, manifest prefetch 128). `writeCostDataset` gains I: of the R ended
runs of source `m`, those that also commit one event snapshot, each in its
own partition. Every snapshot lies in one partition. Requests are the
simulated requests: a page per 1,000 keys of each `List`, and each `Exists`
and `Get`. Metadata Gets are reads of the head pointer and similar keys.
`TestSelectiveMetricsCost` logs every row and enforces the formulas below;
`BenchmarkMetricsDiscoveryRequests` reports the same columns with time.

Fresh index-complete datasets, current → prototype:

| R/L/U/I | Query | Requests | Lists | Pages | Largest listing (keys) | `Exists` | Manifest Gets | Metadata Gets |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 16/16/16/0 | unscoped | 55 → 72 | 2 → 18 | 2 → 18 | 33 → 131 | 1 → 1 | 33 → 17 | 3 → 20 |
| 16/16/256/0 | unscoped | 295 → 72 | 2 → 18 | 2 → 18 | 272 → 851 | 1 → 1 | 273 → 17 | 3 → 20 |
| 16/16/256/0 | `--source` modern | 295 → 24 | 2 → 2 | 2 → 2 | 272 → 32 | 1 → 1 | 273 → 1 | 3 → 4 |
| 16/16/256/0 | `--run-id` historical | 282 → 14 | 2 → 3 | 2 → 3 | 272 → 851 | 1 → 1 | 274 → 3 | 4 → 6 |
| 16/256/16/0 | unscoped | 295 → 792 | 2 → 258 | 2 → 258 | 272 → 851 | 1 → 1 | 273 → 257 | 3 → 260 |
| 16/256/16/0 | `--source` historical | 1,047 → 1,800 | 2 → 258 | 2 → 258 | 272 → 512 | 1 → 257 | 529 → 513 | 259 → 516 |
| 256/16/16/256 | unscoped | 551 → 313 | 2 → 18 | 2 → 19 | 513 → 1,379 | 1 → 1 | 289 → 17 | 3 → 20 |
| 256/16/16/256 | `--source` modern | 551 → 520 | 2 → 2 | 2 → 2 | 512 → 512 | 1 → 257 | 289 → 1 | 3 → 4 |

End-record and data `Get` calls are the same for both queries in every row.
A `--run-id` query of a run whose end record answers makes the same calls in
both, because it discovers nothing.

On the unmigrated layout measured here the prototype falls back on every
query that discovers. It makes exactly the current query's calls plus two
`Exists` and two metadata Gets for its `IndexComplete`: four requests more on
each such query and shape, 294 → 298 for the unscoped query at U = 256, for
example. `TestSelectiveMetricsCost` requires this; the budgets below state
its preconditions.

Time per query, from one run at `-benchtime=1x` on a shared workstation:
single samples of in-memory CPU and allocation, not request latency. The
counts, not the times, are the evidence for S3.

| Layout, R/L/U/I | Query | Current | Prototype |
|---|---|---:|---:|
| fresh, 16/16/16/0 | unscoped | 0.8 ms | 0.8 ms |
| fresh, 16/16/256/0 | unscoped | 3.8 ms | 1.2 ms |
| fresh, 16/16/256/0 | `--source` modern | 4.0 ms | 0.3 ms |
| fresh, 16/16/256/0 | `--run-id` historical | 3.6 ms | 0.6 ms |
| fresh, 16/256/16/0 | unscoped | 3.1 ms | 6.9 ms |
| fresh, 16/256/16/0 | `--source` historical | 15.6 ms | 20.9 ms |
| fresh, 256/16/16/256 | unscoped | 6.2 ms | 4.2 ms |
| fresh, 256/16/16/256 | `--source` modern | 6.5 ms | 4.1 ms |
| unmigrated, 16/16/256/0 | unscoped | 3.7 ms | 2.6 ms |

In the unmigrated row the prototype makes four calls more and measured
faster; single samples on a shared machine do not separate the two.

What the counts show:

- **Unrelated history.** The prototype's manifest Gets do not grow with
  unrelated snapshots: 17 at U = 16 and at U = 256, against 33 and 273 today.
- **Partition enumeration is dataset-wide.** An unscoped `ListPartitions`
  lists the whole `datasets/<id>/` prefix: per snapshot partition, a
  reference, a data object and a canonical manifest, plus the run records.
  At U = 256 that is 851 keys against the 272 of today's segments listing.
  It is not O(relevant metrics).
- **Where the pages come from.** Every listing in these fixtures fits on one
  page except the dataset-wide listing of the I = 256 shape (1,379 keys), so
  the prototype's extra pages are its P leaf listings, one each, plus that
  one page.
- **Per metrics partition.** Each `Manifests` call adds a `List` (a page)
  and a metadata Get. Where each historical metrics record has its own
  partition, every record costs two requests more than today, so the L = 256
  shape costs 792 requests unscoped against 295.
- **Source-filtered `Exists` probes.** With a prefix, `ListPartitions`
  probes a reference per listed partition: 256 for a source with 256 event
  partitions. There the prototype saves 288 manifest Gets and adds 256
  `Exists` and one metadata Get, 31 requests net.

#### Budgets

Terms, for one query:

- P: metrics partitions the query lists.
- M: manifests those listings yield, a snapshot in k matching partitions
  counting k times.
- O: references in those partitions whose canonical manifest is absent, as
  an uncommitted or abandoned write leaves them. `Manifests` tries the
  canonical manifest of each and skips it on `ErrNotFound` (Lode
  CONTRACT_READ_API.md §`Manifests`), so each costs a Get and yields nothing.
- S: snapshots in the dataset.
- D: snapshots whose data the query reads.
- Q: the `Exists` probes of a source-prefixed `ListPartitions`. For each
  partition under the prefix that holds references, it probes the canonical
  manifests in descending ID order until one exists (Lode
  CONTRACT_READ_API.md §`ListPartitions`). A partition costs one probe plus
  one per absent manifest above its newest live one, and a partition with no
  live reference costs one probe per reference and is not returned. Q is zero
  unscoped, where the listed `segments/` keys confirm references.
- C: canonical-only manifests that an unscoped `ListPartitions` loads (Lode
  CONTRACT_READ_API.md §`ListPartitions`); at least the activation snapshot
  on a migrated dataset, and zero with a prefix.
- Xₛ: snapshots that today's query reads and the prototype skips, because
  the metrics predicate and a filter's predicate, of source or of run ID,
  match different objects of the snapshot (see the error semantics above).
  Each skipped read saves a manifest reload and a pointer read. It is zero
  where every metrics partition's snapshot holds records of that partition's
  source and run alone.
- Xₒ: the data objects of those snapshots, one Get each.
- K: keys under the `ListPartitions` prefix, and kᵢ the keys of the i-th
  metrics partition's listing. Every listing costs at least one page, an
  empty one included.

On an index-complete dataset, against the current query:

| Call class | Prototype | Change from the current query |
|---|---|---|
| `List` | 2 + P | + P |
| pages | pages(run records) + max(1, ⌈K / 1,000⌉) + Σ max(1, ⌈kᵢ / 1,000⌉) | + ΔPages |
| manifest Get | 1 + C + M + O + D | + C + O − (S − M) − Xₛ |
| `Exists` | 1 + Q | + Q |
| metadata Get | current + P + 1 − Xₛ | + P + 1 − Xₛ |
| run-record Get | current | 0 |
| data Get | current − Xₒ | − Xₒ |

ΔPages is max(1, ⌈K / 1,000⌉) + Σ max(1, ⌈kᵢ / 1,000⌉) less the pages of
today's segments listing. The change in requests is therefore
ΔPages + P + 1 + Q + C + O − (S − M) − 2Xₛ − Xₒ.

The table holds under two conditions. First, the head pointer names a live
head that the view has confirmed complete, and no commit moves it during the
query. Lode then answers each `IndexComplete` and each `RequireComplete`
listing from the pointer read alone. Second, retention expires no snapshot
during the query. Outside these conditions the cost differs, and these
fixtures measure none of it:

- A commit whose canonical manifest is published before a check costs that
  check a second pointer Get and the new head's manifest Get; the view then
  remembers the head it confirmed, so later checks read the pointer alone.
  A check between the pointer's update and that publication resolves a
  pending head (Lode CONTRACT_CORE.md §Head Pointer), and so does every check
  without a pointer. That cost lies outside this budget.
- A `Manifests` call whose loads observe no surviving manifest of its
  partition yields nothing, and Lode then confirms that the dataset has
  committed snapshots, with a pointer Get and an `Exists` (Lode
  CONTRACT_READ_API.md §`Manifests`). A manifest loaded before it expires,
  ahead of the caller by prefetch, is still yielded and adds no such check.

`TestSelectiveMetricsCost` enforces every row of this table but the pages on
fresh datasets, where C = O = Xₛ = Xₒ = 0, every snapshot lies in one
partition so M = P, and every partition's newest reference is live. There
each leaf listing holds two keys, so ΔPages = P plus the pages the
dataset-wide listing adds over the segments listing; the log reports the
pages. `TestSelectiveMetrics_MixedSnapshot` enforces the Xₛ and Xₒ rows on
its two cases. The C, O, multi-partition and orphan-probe terms come from
Lode's contracts; these fixtures do not measure them.

On an unmigrated dataset the prototype makes the current query's calls plus
those of one `IndexComplete`. On the measured layout, format 1.2.0 without
the completeness marker and with a pointer that names a live canonical head,
those are two pointer Gets and two `Exists`, the marker's and the head
manifest's. Without a pointer, Lode resolves the head instead of confirming
it, at a cost this change did not measure. A `--run-id` query that an end
record answers calls nothing more.

#### Proposal

A bounded production change, for the owner's decision and not made here:

1. Keep `endedRuns` and `readEndMetrics` unchanged.
2. On `IndexComplete` true, discover metrics snapshots as the prototype
   does, including the check of `IndexComplete` after the listings. Keep
   `ds.Snapshots()` when either check reports false, or when a `Manifests`
   call yields `ErrIndexIncomplete`.
3. Adopt the error semantics above, documented in CONTRACT_CLI.md
   §`stats metrics`.

Acceptance: the budgets above, held by `TestSelectiveMetricsCost` against
the production query on the fixtures and layouts measured here. Every oracle
row, the whole-record comparison, the snapshot order and tie, the
unreadable-manifest and mixed-snapshot cases, the concurrent append, the
missing partition copy, and the fallback, run against the production query.

#### Recommendation

Existing primitives meet the requirement only in part. The prototype removes
the manifest reads of unrelated snapshots, which grow with event history. In
their place it lists the whole dataset, lists each metrics partition, and
reads a pointer for each. Under `--source` it also probes a reference per
partition of the source. It pays when the saved requests exceed the added
ones, that is when S − M + 2Xₛ + Xₒ > ΔPages + P + 1 + Q + C + O, under the
two conditions the table assumes. In these fixtures
that holds with many unrelated event snapshots: 295 → 72 requests unscoped
at U = 256. It fails where historical metrics records each have their own
partition (295 → 792 at L = 256), and on a small dataset (55 → 72).

The recommendation is not to change production on these synthetic figures.
First count the consumer dataset's terms, S, P, M, O, Q, C, Xₛ, Xₒ and the
listing sizes, with the meter's classes. Adopt the proposal when the inequality holds
there with a margin. Otherwise keep the current complete path. Either way,
the owner decides the error-semantics change separately.

## Dataset Compression Under `strict`

`BenchmarkLodeClient_WriteEvents_Compression` in `quarry/lode` measures one
strict commit of one item event into a memory store. Before timing, the
benchmark seeds a dataset with the setting under test, and the client adopts
the head's settings, as every Quarry writer does:

```
cd quarry && go test -run '^$' -bench 'WriteEvents_Compression' -benchmem -count 5 -benchtime 2000x ./lode/
```

The table gives medians across five runs of 2,000 commits each on macOS
arm64 (Apple M5) with Go 1.27.3, `GOMAXPROCS=10`, and Lode v0.18.2.
After timing ends, the benchmark reports two sizes per measured commit.
`stored-B/op` sums the data-object sizes that the manifests record.
`stored-total-B/op` is the growth of the whole store across the measured
commits: data objects and manifests. The latest pointer existed before
timing and each commit rewrites it, so it adds almost nothing. Neither size
counts the seed snapshot.

| Compression | Checksum | Time per commit | Data bytes per commit | Total bytes per commit | Bytes allocated | Allocations |
|---|---|---:|---:|---:|---:|---:|
| None | None | 13.9 µs | 315.9 | 1,696 | 9,670 | 101 |
| gzip | SHA-256 | 127.4 µs | 228.4 | 1,854 | 1,089,170 | 128 |
| zstd | SHA-256 | 22.0 µs | 224.1 | 1,852 | 16,620 | 108 |

For commits of one small event, zstd stores 29% fewer data bytes than
uncompressed JSONL, but the store holds 9% more bytes in total: the
manifests grow by about 248 bytes per commit, more than the
92 bytes that compression saves. Payloads that compress well shift that balance toward compression, by the
bytes that compression saves per commit.
The checksum gives each data object a verified digest at that cost.

Lode v0.18.2 reuses zstd encoders across streams. In this benchmark a zstd
commit took about 1.6 times as long as an uncompressed commit, and a gzip
commit took about 5.8 times as long as a zstd commit. The timings cover
local write costs for one small event per snapshot. Storage latency and
larger payloads can change the trade-off.
