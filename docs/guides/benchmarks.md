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
`event_type=metrics`, and under `--run-id` names that run. It sorts the
loaded snapshots by `CreatedAt`, then by ID, which is Lode's order, and
applies the current selection loop unchanged. When `IndexComplete` reports
false, or any `Manifests` call yields `ErrIndexIncomplete`, it falls back to
`ds.Snapshots()`.

#### Oracle agreement

The oracle, clock-step and unreadable-record checks of the current query now
take the query as a parameter. `TestSelectiveMetrics_Oracle` runs the
prototype through them, so its expected results come from the current
query's tests, not from the prototype. Every row passes, with no mismatch.
That covers modern-only and mixed histories, historical metrics records
with no start or end record, a migrated index-complete dataset, ties, filters,
invalid records, and the one-hour boundary. Neither query uses a snapshot ID
as commit order or reads a head as a change detector. Both compare
`CreatedAt` with an end's time, and the ID only breaks a tie of `CreatedAt`.

`TestSelectiveMetrics_IncompleteIndexFallback` builds an unmigrated
format 1.2.0 dataset, where `IndexComplete` reports false. It holds the
prototype to the oracle's results there, including historical metrics
records, and requires at least the current query's manifest `Get` calls,
which shows the complete scan ran. `TestSelectiveMetricsCost` also requires
both queries to return the same record for every query and shape it
measures.

Not tested: an older writer appending an unindexed head between
`ListPartitions` and a `Manifests` call. The prototype falls back on
`ErrIndexIncomplete` from any `Manifests` call, but no fixture yet makes
that happen mid-query.

#### Error semantics: a proposed change for the owner's decision

The prototype implements the selective behavior. A manifest outside the
metrics partitions is never loaded, so an unreadable one does not fail the
query. Every manifest the selective path loads is validated by `Manifests`,
and an unreadable one fails the query. A metrics query is therefore no
longer an incidental integrity audit of the whole dataset.
`TestSelectiveMetrics_UnrelatedManifest` holds both sides:

| Dataset | Unreadable manifest | Current query | Prototype |
|---|---|---|---|
| index-complete | an older event snapshot of another run | fails | answers |
| unmigrated (`IndexComplete` false) | the same | fails | fails (complete scan) |
| either | an older metrics snapshot | fails | fails |
| either | a metrics record's data object, or an end record | fails | fails |

The last two rows come from `checkUnreadableRecordFails`, which the
prototype passes unchanged. This is a semantic change. Production adopts it
only on the owner's decision, with these tests.

#### Concurrent publication

Lode's guarantees, from its contracts at v0.19.0:

- A format 1.3.0 Hive commit persists each touched partition's `reference`
  before it advances `latest` with `CompareAndSwap` (Lode
  CONTRACT_LAYOUT.md §Design Invariant). A snapshot committed before a
  listing starts therefore has its references in that listing.
- On an index-complete dataset, a partition-filtered `Manifests` is complete
  for all committed history without unfiltered reconciliation. With
  `RequireComplete` it yields `ErrIndexIncomplete` when `IndexComplete` is
  false (Lode CONTRACT_READ_API.md §`Manifests`). An older writer's unindexed
  append makes `IndexComplete` false (CONTRACT_LAYOUT.md §Design Invariant).
- `(Partition, ID)` order is not commit order. Consumers that must observe
  every commit reconcile against full snapshot enumeration (Lode
  CONTRACT_READ_API.md §Cursors vs Commit Order).
- A manifest that disappears between listing and load is skipped
  (CONTRACT_READ_API.md §`Manifests`).

Lode gives no atomic view across successive listings. `ListPartitions` is one
store `List`, and each `Manifests` call makes its own. A partition that a
concurrent commit creates after the `ListPartitions` listing is missed; a
snapshot that commits into a listed partition before that partition's
`Manifests` listing is seen. The guarantee is thus: every metrics snapshot
whose commit completed before `ListPartitions` began is considered, given a
store whose `List` reflects completed writes, as S3's does. A snapshot that
commits during the query may or may not be. The query keeps a maximum, so
its answer is at least as late as the latest metrics committed before it
began. The current query gives the same guarantee from its single
`Snapshots` listing, and end records are listed separately in both. No
completeness claim holds for commits concurrent with the query, in either.

#### Measured cost

Synthetic, in memory, Lode v0.19.0, the same fixtures and meter for both,
one query at a time with the queries' own internal concurrency (16 end
reads, manifest prefetch 128). `writeCostDataset` gains I: of the R ended
runs of source `m`, those that also commit one event snapshot, each in its
own partition. "Other Gets" are dataset metadata reads, such as the head
pointer and the completeness marker. `TestSelectiveMetricsCost` logs every
row; `BenchmarkMetricsDiscoveryRequests` reports them with time per query.
Pages are simulated at 1,000 keys.

| Shape (R/L/U/I) | Query | Lists cur → sel | Keys listed cur → sel | `Exists` cur → sel | Manifest Gets cur → sel | Other Gets cur → sel |
|---|---|---:|---:|---:|---:|---:|
| 16/16/16/0 | unscoped | 2 → 18 | 65 → 196 | 1 → 1 | 33 → 17 | 3 → 19 |
| 16/16/256/0 | unscoped | 2 → 18 | 305 → 916 | 1 → 1 | 273 → 17 | 3 → 19 |
| 16/16/256/0 | `--source` modern | 2 → 2 | 304 → 32 | 1 → 1 | 273 → 1 | 3 → 3 |
| 16/16/256/0 | `--run-id` historical | 2 → 3 | 305 → 886 | 1 → 1 | 274 → 3 | 4 → 5 |
| 16/256/16/0 | unscoped | 2 → 258 | 305 → 1,396 | 1 → 1 | 273 → 257 | 3 → 259 |
| 16/256/16/0 | `--source` historical | 2 → 258 | 272 → 1,024 | 1 → 257 | 529 → 513 | 259 → 515 |
| 256/16/16/256 | unscoped | 2 → 18 | 801 → 1,924 | 1 → 1 | 289 → 17 | 3 → 19 |
| 256/16/16/256 | `--source` modern | 2 → 2 | 800 → 1,024 | 1 → 257 | 289 → 1 | 3 → 3 |

End-record and data `Get` calls are the same for both queries in every row:
R end reads for unscoped and modern-source queries, and one data read per
metrics record a query reads.

What the counts show:

- **Unrelated history.** The prototype's manifest `Get` calls do not grow
  with U (`TestSelectiveMetricsCost` requires it): 17 at U = 16 and at
  U = 256, against 33 and 273 today.
- **Partition enumeration is dataset-wide.** An unscoped `ListPartitions`
  lists the whole `datasets/<id>/` prefix: references, canonical manifests,
  data objects and run records. Its keys grow with every snapshot and run,
  about three keys per snapshot partition. At 1,000 keys a page, 256
  unrelated snapshots cost one page more than today's segments listing. The
  cost is not O(relevant metrics).
- **Per metrics partition.** Each `Manifests` call adds one `List` and one
  metadata `Get` for its completeness check. A dataset with many historical
  metrics records, one partition each, costs more requests selectively than
  today: at L = 256, 258 `List` calls against 2.
- **Source-filtered `Exists` probes.** With a prefix, `ListPartitions`
  confirms each listed partition's reference with an `Exists`: 257 for a
  source with 256 event partitions and no metrics partition. That offsets
  the saved manifest `Get` calls one for one in this fixture.

Time per query is in the benchmark's `ns/op`. In memory it measures CPU and
allocation, not request latency, so the counts above, not the times, are
the evidence for S3. One run at `-benchtime=1x` on a shared workstation,
single samples:

| Shape (R/L/U/I) | Query | Current | Prototype |
|---|---|---:|---:|
| 16/16/256/0 | unscoped | 6.2 ms | 1.9 ms |
| 16/16/256/0 | `--source` modern | 6.2 ms | 0.3 ms |
| 16/256/16/0 | unscoped | 6.2 ms | 14.5 ms |
| 16/256/16/0 | `--source` historical | 19.2 ms | 38.5 ms |
| 256/16/16/256 | unscoped | 7.3 ms | 26.7 ms |
| 256/16/16/256 | `--source` modern | 7.6 ms | 4.1 ms |

#### Proposal and acceptance budgets

A bounded production change, for the owner's decision and not made here:

1. Keep `endedRuns` and `readEndMetrics` unchanged.
2. On `IndexComplete` true, discover metrics snapshots as the prototype
   does; on false, or on `ErrIndexIncomplete` from any `Manifests` call,
   keep `ds.Snapshots()`.
3. Adopt the error semantics above, documented in CONTRACT_CLI.md
   §`stats metrics`, with `TestSelectiveMetrics_UnrelatedManifest` as its
   test.

Acceptance budgets, with P the matching metrics partitions, M the metrics
snapshots in them, D the metrics records whose data the query reads, K the
keys under the listed prefix, and Q the partitions under a source prefix:

- Manifest `Get` calls at most 1 + M + D on an index-complete dataset,
  independent of unrelated snapshots.
- `List` calls at most 2 + P; keys listed at most K plus the run-record
  listing; `Exists` calls at most Q + 1 under `--source`, and 1 otherwise.
- Every oracle row unchanged, the fallback test, and the unrelated-manifest
  test, run against the production query.

#### Recommendation

Existing primitives meet the requirement only in part. The prototype removes
manifest reads of unrelated snapshots, which is the term that grows with
event history. It replaces them with a dataset-wide key listing, a `List`
and a metadata `Get` per metrics partition, and, under `--source`, an
`Exists` per partition of the source. It is a clear reduction where event
snapshots outnumber metrics partitions, and a regression where historical
metrics records dominate.

The recommendation is not to change production on these synthetic figures
alone. First, count the consumer dataset's terms, U against P and the
partitions per source, with the meter's classes. Adopt the proposal above
when unrelated snapshots dominate there. Otherwise keep the current complete
path. Either way, the owner decides the error-semantics change separately.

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
