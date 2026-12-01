package lode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/maintain"

	"github.com/pithecene/quarry/iox"
	"github.com/pithecene/quarry/metrics"
	"github.com/pithecene/quarry/types"
)

// metricsPageSize is the keys one S3 ListObjectsV2 response holds. The memory
// store returns a listing whole, so pages are simulated from the keys.
const metricsPageSize = 1000

// errInjected is the failure metricsMeter gives a Get of a key it fails.
var errInjected = errors.New("injected read failure")

// Classes of key that metricsMeter counts apart.
const (
	classRunRecord = "run record"
	classManifest  = "snapshot manifest"
	classData      = "data object"
	classOther     = "dataset metadata"
)

var manifestKey = regexp.MustCompile(`/segments/[^/]+/(manifest\.json|reference)$`)

// keyClass names the class of a store key or listed prefix of dataset quarry.
func keyClass(key string) string {
	switch {
	case strings.HasPrefix(key, RunRecordPrefix("quarry")):
		return classRunRecord
	case manifestKey.MatchString(key), strings.HasSuffix(key, "/segments/"):
		return classManifest
	case strings.HasPrefix(key, "datasets/quarry/partitions/") || strings.HasPrefix(key, "datasets/quarry/data/"):
		return classData
	default:
		return classOther
	}
}

// metricsCost is what one query asked of the store: logical calls at the
// store interface, by operation and key class. Pages are simulated.
type metricsCost struct {
	Calls     map[string]int64 // "<op> <class>"
	Listed    map[string]int64 // keys that List returned, by class of prefix
	Keys      int64            // keys that List returned
	Pages     int64            // simulated: ⌈keys / 1,000⌉, at least 1 per List
	MaxList   int64            // keys of the largest single List
	ReadBytes int64
}

func (c metricsCost) get(op, class string) int64 { return c.Calls[op+" "+class] }

// metricsMeter wraps a store, counts each call by key class, and fails a Get
// of any key that fail matches. It calls onList, when set, before each List
// reaches the store.
type metricsMeter struct {
	lode.RangeStore
	fail   func(key string) bool
	onList func(prefix string)

	mu   sync.Mutex // guards cost
	cost metricsCost
}

func newMetricsCost() metricsCost {
	return metricsCost{Calls: map[string]int64{}, Listed: map[string]int64{}}
}

func newMetricsMeter(inner lode.RangeStore) *metricsMeter {
	return &metricsMeter{RangeStore: inner, cost: newMetricsCost()}
}

func (m *metricsMeter) count(op, key string, keys, read int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cost.Calls[op+" "+keyClass(key)]++
	m.cost.Keys += keys
	m.cost.ReadBytes += read
	if op == "List" {
		m.cost.Listed[keyClass(key)] += keys
		m.cost.Pages += 1 + max(keys-1, 0)/metricsPageSize
		m.cost.MaxList = max(m.cost.MaxList, keys)
	}
}

// take returns the counts so far and starts again from zero.
func (m *metricsMeter) take() metricsCost {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.cost
	m.cost = newMetricsCost()
	return c
}

func (m *metricsMeter) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	if m.fail != nil && m.fail(path) {
		m.count("Get", path, 0, 0)
		return nil, errInjected
	}
	rc, err := m.RangeStore.Get(ctx, path)
	if err != nil {
		m.count("Get", path, 0, 0)
		return nil, err
	}
	raw, err := io.ReadAll(rc)
	iox.DiscardClose(rc)
	m.count("Get", path, 0, int64(len(raw)))
	return io.NopCloser(bytes.NewReader(raw)), err
}

func (m *metricsMeter) List(ctx context.Context, prefix string) ([]string, error) {
	if m.onList != nil {
		m.onList(prefix)
	}
	keys, err := m.RangeStore.List(ctx, prefix)
	m.count("List", prefix, int64(len(keys)), 0)
	return keys, err
}

func (m *metricsMeter) Exists(ctx context.Context, path string) (bool, error) {
	m.count("Exists", path, 0, 0)
	return m.RangeStore.Exists(ctx, path)
}

func (m *metricsMeter) ReadRange(ctx context.Context, path string, offset, length int64) ([]byte, error) {
	if m.fail != nil && m.fail(path) {
		m.count("Get", path, 0, 0)
		return nil, errInjected
	}
	raw, err := m.RangeStore.ReadRange(ctx, path, offset, length)
	m.count("Get", path, 0, int64(len(raw)))
	return raw, err
}

func (m *metricsMeter) ReaderAt(ctx context.Context, path string) (io.ReaderAt, error) {
	m.count("Get", path, 0, 0)
	return m.RangeStore.ReaderAt(ctx, path)
}

// metricsFixture writes runs through the real write path into one memory
// store.
type metricsFixture struct {
	tb    testing.TB
	store lode.RangeStore
}

func newMetricsFixture(tb testing.TB) *metricsFixture {
	return &metricsFixture{tb: tb, store: lode.NewMemory()}
}

// fixtureDay is the day partition of every fixture run.
const fixtureDay = "2026-02-03"

// at is an instant hours after the start of fixtureDay.
func at(hours float64) time.Time {
	return time.Date(2026, 2, 3, 0, 0, 0, 0, time.UTC).Add(time.Duration(hours * float64(time.Hour)))
}

func (f *metricsFixture) client(source, runID string) *LodeClient {
	f.tb.Helper()
	c, err := NewLodeClientWithFactory(f.tb.Context(), Config{Dataset: "quarry", Source: source, Category: "cat", Day: fixtureDay, RunID: runID}, lode.Use(f.store))
	if err != nil {
		f.tb.Fatal(err)
	}
	return c
}

// started writes the run's start record.
func (f *metricsFixture) started(source, runID string) *LodeClient {
	f.tb.Helper()
	c := f.client(source, runID)
	if err := c.WriteStartRecord(f.tb.Context(), &types.RunMeta{RunID: runID, Attempt: 1}, at(0), nil); err != nil {
		f.tb.Fatal(err)
	}
	return c
}

// ended writes the run's start record and an end record that ended at end,
// with metrics when collected.
func (f *metricsFixture) ended(source, runID string, end time.Time, collected bool) {
	f.tb.Helper()
	f.endRecord(f.started(source, runID), runID, end, collected)
}

// endOnly writes an end record with metrics and no start record.
func (f *metricsFixture) endOnly(source, runID string, end time.Time) {
	f.tb.Helper()
	f.endRecord(f.client(source, runID), runID, end, true)
}

func (f *metricsFixture) endRecord(c *LodeClient, runID string, end time.Time, collected bool) {
	f.tb.Helper()
	rec := RunEnd{EndedAt: end}
	if collected {
		rec.Metrics = &metrics.Snapshot{RunID: runID, Policy: "strict", Executor: "e", StorageBackend: "fs"}
	}
	if err := c.WriteEndRecord(f.tb.Context(), rec); err != nil {
		f.tb.Fatal(err)
	}
}

// legacy commits a metrics record of an earlier release with time ts, or
// with tsText when it is not empty, and returns its snapshot.
func (f *metricsFixture) legacy(source, runID string, ts time.Time, tsText string) *lode.Snapshot {
	f.tb.Helper()
	c := f.client(source, runID)
	record := toMetricsRecordMap(metrics.Snapshot{RunID: runID, Policy: "strict"}, c.config, ts)
	if tsText != "" {
		record["ts"] = tsText
	}
	snap, err := c.dataset.Write(f.tb.Context(), lode.R(record), c.snapshotMetadata())
	if err != nil {
		f.tb.Fatal(err)
	}
	return snap
}

// events commits n events of size bytes each in one snapshot of the run.
func (f *metricsFixture) events(c *LodeClient, first, n, size int) {
	f.tb.Helper()
	events := make([]*types.EventEnvelope, n)
	for i := range events {
		events[i] = &types.EventEnvelope{
			ContractVersion: types.ContractVersion, EventID: fmt.Sprintf("e%d", first+i), RunID: c.config.RunID, Seq: int64(first + i),
			Type: types.EventTypeItem, Ts: "2026-02-03T01:00:00Z", Attempt: 1,
			Payload: map[string]any{"item_type": "page", "body": strings.Repeat("x", size)},
		}
	}
	if err := c.WriteEvents(f.tb.Context(), "quarry", c.config.RunID, events); err != nil {
		f.tb.Fatal(err)
	}
}

func (f *metricsFixture) put(key, body string) {
	f.tb.Helper()
	if err := f.store.Put(f.tb.Context(), key, strings.NewReader(body)); err != nil {
		f.tb.Fatal(err)
	}
}

// migrate rewrites every snapshot as a format 1.2.0 writer left it, then
// upgrades the dataset with maintain.MigrateIndexFirst.
func (f *metricsFixture) migrate() {
	f.tb.Helper()
	f.migrateWith(nil)
}

// migrateWith migrates as migrate does, applying edit to each manifest as it
// rewrites it, when edit is not nil.
func (f *metricsFixture) migrateWith(edit func(manifest map[string]any)) {
	f.tb.Helper()
	ctx := f.tb.Context()
	f.unmigratedWith(edit)
	if _, err := maintain.MigrateIndexFirst(ctx, lode.Use[lode.Store](f.store), "quarry"); err != nil {
		f.tb.Fatalf("MigrateIndexFirst: %v", err)
	}
	// Lode's API, not the marker's presence, decides completeness: an older
	// writer can append an unindexed head while the marker stays.
	if complete := f.indexComplete(); !complete {
		f.tb.Fatal("migrated dataset: IndexComplete = false; want true")
	}
}

// indexComplete reports what a fresh view's IndexComplete reports.
func (f *metricsFixture) indexComplete() bool {
	f.tb.Helper()
	ds, _, _, err := openReadStore(f.tb.Context(), "quarry", lode.Use(f.store))
	if err != nil {
		f.tb.Fatal(err)
	}
	complete, err := ds.IndexComplete(f.tb.Context())
	if err != nil {
		f.tb.Fatal(err)
	}
	return complete
}

// unmigrated rewrites every snapshot as a format 1.2.0 writer left it, with a
// partition manifest copy in place of each reference and no index-complete
// marker.
func (f *metricsFixture) unmigrated() {
	f.tb.Helper()
	f.unmigratedWith(nil)
}

func (f *metricsFixture) unmigratedWith(edit func(manifest map[string]any)) {
	f.tb.Helper()
	keys, err := f.store.List(f.tb.Context(), "datasets/quarry/")
	if err != nil {
		f.tb.Fatal(err)
	}
	manifests := map[string]string{} // by segment directory name
	for _, key := range keys {
		if strings.HasPrefix(key, "datasets/quarry/segments/") && strings.HasSuffix(key, "/manifest.json") {
			manifests[strings.Split(key, "/")[3]] = f.downgrade(key, edit)
		}
	}
	for _, key := range keys {
		dir, ok := strings.CutSuffix(key, "/reference")
		if !ok || !strings.HasPrefix(key, "datasets/quarry/partitions/") {
			continue
		}
		f.overwrite(dir+"/manifest.json", manifests[dir[strings.LastIndex(dir, "/")+1:]])
		f.remove(key)
	}
	f.remove("datasets/quarry/index-complete.json")
}

// downgrade rewrites the canonical manifest at key as a format 1.2.0 writer
// left it, applying edit when it is not nil, and returns what it wrote.
func (f *metricsFixture) downgrade(key string, edit func(manifest map[string]any)) string {
	f.tb.Helper()
	var m map[string]any
	rc, err := f.store.Get(f.tb.Context(), key)
	if err != nil {
		f.tb.Fatal(err)
	}
	err = json.NewDecoder(rc).Decode(&m)
	iox.DiscardClose(rc)
	if err != nil {
		f.tb.Fatal(err)
	}
	m["format_version"] = "1.2.0"
	delete(m, "publication_protocol")
	delete(m, "partition_index")
	if edit != nil {
		edit(m)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		f.tb.Fatal(err)
	}
	f.overwrite(key, string(raw))
	return string(raw)
}

func (f *metricsFixture) overwrite(key, body string) {
	f.tb.Helper()
	f.remove(key)
	f.put(key, body)
}

func (f *metricsFixture) remove(key string) {
	f.tb.Helper()
	if err := f.store.Delete(f.tb.Context(), key); err != nil && !errors.Is(err, lode.ErrNotFound) {
		f.tb.Fatal(err)
	}
}

// metricsQuery is QueryLatestMetrics, or a prototype with its signature.
type metricsQuery func(ctx context.Context, factory lode.Factory[lode.RangeStore], dataset, runID, source string) (map[string]any, error)

// latestOf runs query over store and names its result as "<run_id>@<ts>",
// "none" for ErrNoMetricsFound, or "error(<cause>)" for any other failure.
func latestOf(tb testing.TB, query metricsQuery, store lode.RangeStore, runID, source string) string {
	tb.Helper()
	record, err := query(tb.Context(), lode.Use(store), "quarry", runID, source)
	return outcome(record, err)
}

// outcome names a query's result as latestOf does. The causes are a read
// failure the meter injected, a malformed run record, and a metrics time
// that does not parse; any other failure names its message.
func outcome(record map[string]any, err error) string {
	var parse *time.ParseError
	switch {
	case errors.Is(err, ErrNoMetricsFound):
		return "none"
	case errors.Is(err, errInjected):
		return "error(read)"
	case errors.Is(err, errMalformedRecord):
		return "error(malformed)"
	case errors.As(err, &parse):
		return "error(time)"
	case err != nil:
		return "error(" + err.Error() + ")"
	}
	return toString(record["run_id"]) + "@" + toString(record["ts"])
}

// ts is how a result names an instant: RFC 3339 with nanoseconds as an end
// record keeps it, or whole seconds as a metrics record keeps it.
func ts(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// TestQueryLatestMetrics_Semantics holds the query to results stated from its
// contract (CONTRACT_CLI.md §stats metrics), not from its code: the run that
// ended last, by an end record's ended_at or a metrics record's ts. The
// contract names no winner of a tie; the ties row holds current behavior.
func TestQueryLatestMetrics_Semantics(t *testing.T) {
	t.Parallel()
	checkMetricsOracle(t, checkLatest(QueryLatestMetrics))
}

// oracleCheck holds a query of the dataset in store to the result want that
// the oracle states, in the form latestOf names it.
type oracleCheck func(t *testing.T, store lode.RangeStore, runID, source, want string)

// checkLatest is the oracleCheck that compares query's result with want.
func checkLatest(query metricsQuery) oracleCheck {
	return func(t *testing.T, store lode.RangeStore, runID, source, want string) {
		t.Helper()
		if got := latestOf(t, query, store, runID, source); got != want {
			t.Errorf("run %q source %q: latest = %s, want %s", runID, source, got, want)
		}
	}
}

// checkMetricsOracle holds check to the results that
// TestQueryLatestMetrics_Semantics states.
func checkMetricsOracle(t *testing.T, check oracleCheck) {
	t.Helper()
	type query struct{ runID, source, want string }
	for _, tc := range []struct {
		name    string
		build   func(f *metricsFixture)
		queries []query
	}{
		{
			name: "modern only: the latest ended_at",
			build: func(f *metricsFixture) {
				f.ended("a", "r2", at(2), true)
				f.ended("a", "r1", at(1), true)
				f.ended("a", "r3", at(3), false)
			},
			queries: []query{{"", "", "r2@" + ts(at(2))}, {"r3", "", "none"}, {"r1", "", "r1@" + ts(at(1))}},
		},
		{
			// Event snapshots, so the dataset opens and the snapshots are read,
			// and no metrics record anywhere.
			name: "modern only with event snapshots",
			build: func(f *metricsFixture) {
				f.ended("a", "r1", at(1), true)
				c := f.started("a", "r2")
				f.events(c, 1, 2, 16)
				f.endRecord(c, "r2", at(2), true)
				c = f.started("b", "r3")
				f.events(c, 1, 1, 16)
				f.endRecord(c, "r3", at(3), false)
			},
			queries: []query{
				{"", "", "r2@" + ts(at(2))}, {"", "a", "r2@" + ts(at(2))}, {"", "b", "none"}, {"r3", "", "none"}, {"r1", "", "r1@" + ts(at(1))},
			},
		},
		{
			name: "historical only and mixed, one source each",
			build: func(f *metricsFixture) {
				f.legacy("hist", "h1", at(2), "")
				f.legacy("hist", "h2", at(1), "")
				f.ended("late-legacy", "r1", at(2), true)
				f.legacy("late-legacy", "h3", at(3), "")
				f.legacy("late-end", "h4", at(2), "")
				f.ended("late-end", "r2", at(3), true)
			},
			queries: []query{
				{"", "hist", "h1@" + ts(at(2))},
				{"h2", "", "h2@" + ts(at(1))},
				{"", "late-legacy", "h3@" + ts(at(3))},
				{"", "late-end", "r2@" + ts(at(3))},
			},
		},
		{
			name: "a run's end record displaces its own later metrics record",
			build: func(f *metricsFixture) {
				f.ended("a", "r1", at(1), true)
				f.legacy("a", "r1", at(5), "")
				f.ended("a", "r2", at(2), true)
			},
			queries: []query{{"", "", "r2@" + ts(at(2))}, {"r1", "", "r1@" + ts(at(1))}},
		},
		{
			// CONTRACT_RUN.md §End Record: metrics_persisted holds when the metrics
			// are in a metrics record and the end record holds none.
			name: "a backfilled end record without metrics leaves its run's metrics record eligible",
			// The rebuild writes the pair (CONTRACT_RUN.md §Backfilled Run Records)
			// from the run's metrics record and its one terminal event.
			build: func(f *metricsFixture) {
				f.legacy("a", "r1", at(1), "")
				end := &types.EventEnvelope{
					ContractVersion: types.ContractVersion, EventID: "e1", RunID: "r1", Seq: 1,
					Type: types.EventTypeRunComplete, Ts: formatRecordTime(at(4)), Attempt: 1, Payload: map[string]any{},
				}
				if err := f.client("a", "r1").WriteEvents(f.tb.Context(), "quarry", "r1", []*types.EventEnvelope{end}); err != nil {
					f.tb.Fatal(err)
				}
				report, err := RebuildRunRecords(f.tb.Context(), "quarry", lode.Use(f.store), RebuildOptions{})
				if err != nil || report.StartsWritten != 1 || report.EndsWritten != 1 {
					f.tb.Fatalf("rebuild = %+v, %v; want one start and one end written", report, err)
				}
			},
			queries: []query{{"", "", "r1@" + ts(at(1))}, {"r1", "", "r1@" + ts(at(1))}},
		},
		{
			name: "source and run filters",
			build: func(f *metricsFixture) {
				f.ended("a", "r1", at(1), true)
				f.ended("a b", "r2", at(2), true)
				f.legacy("b", "h1", at(3), "")
				f.legacy("a", "h2", at(0.5), "")
			},
			queries: []query{
				{"", "a", "r1@" + ts(at(1))},
				{"", "a b", "r2@" + ts(at(2))},
				{"", "b", "h1@" + ts(at(3))},
				{"", "c", "none"},
				{"h2", "", "h2@" + ts(at(0.5))},
				{"r1", "b", "none"},
				{"r", "", "none"},
			},
		},
		{
			name: "ties, current behavior: the greater run ID, then an end record, then the later snapshot",
			build: func(f *metricsFixture) {
				f.ended("ends", "r2", at(2), true)
				f.ended("ends", "r1", at(2), true)
				f.ended("both", "r3", at(2), true)
				f.legacy("both", "r9", at(2), "")
				f.legacy("records", "h9", at(2), "")
				f.legacy("records", "h1", at(2), "")
			},
			queries: []query{
				{"", "ends", "r2@" + ts(at(2))}, {"", "both", "r3@" + ts(at(2))}, {"", "records", "h1@" + ts(at(2))},
			},
		},
		{
			name: "an end record without a start record names no run",
			build: func(f *metricsFixture) {
				f.ended("a", "r1", at(1), true)
				f.endOnly("a", "r2", at(5))
			},
			queries: []query{{"", "", "r1@" + ts(at(1))}, {"r2", "", "none"}},
		},
		{
			name: "a started run without an end record answers by its metrics record",
			build: func(f *metricsFixture) {
				f.started("a", "r2")
				f.legacy("a", "r2", at(3), "")
				f.ended("a", "r1", at(2), true)
			},
			queries: []query{{"", "", "r2@" + ts(at(3))}},
		},
		{
			name: "run records without any snapshot",
			build: func(f *metricsFixture) {
				f.ended("a", "r1", at(1), true)
			},
			queries: []query{{"", "", "r1@" + ts(at(1))}},
		},
		{
			name:    "an empty store",
			build:   func(*metricsFixture) {},
			queries: []query{{"", "", "none"}, {"r1", "", "none"}},
		},
		{
			name: "a metrics record whose time does not parse fails each query that reads it",
			build: func(f *metricsFixture) {
				f.ended("a", "r1", at(1), true)
				f.legacy("b", "h1", at(0), "not-a-time")
			},
			queries: []query{{"", "", "error(time)"}, {"", "b", "error(time)"}, {"", "a", "r1@" + ts(at(1))}, {"r1", "", "r1@" + ts(at(1))}},
		},
		{
			name: "an end record that is not JSON fails each query that reads it",
			build: func(f *metricsFixture) {
				f.ended("a", "r1", at(1), true)
				f.started("b", "r2")
				f.put(RunRecordDir(Config{Dataset: "quarry", Source: "b", Category: "cat", Day: fixtureDay, RunID: "r2"})+EndRecordName, "{")
			},
			queries: []query{{"", "", "error(malformed)"}, {"r2", "", "error(malformed)"}, {"", "a", "r1@" + ts(at(1))}},
		},
		{
			name: "an end record with another run's metrics fails",
			build: func(f *metricsFixture) {
				c := f.started("a", "r1")
				if err := c.WriteEndRecord(f.tb.Context(), RunEnd{EndedAt: at(1), Metrics: &metrics.Snapshot{RunID: "r2"}}); err != nil {
					f.tb.Fatal(err)
				}
			},
			queries: []query{{"", "", "error(malformed)"}, {"r1", "", "error(malformed)"}},
		},
		{
			name: "migrated index-complete: metrics records that no run record represents",
			build: func(f *metricsFixture) {
				f.legacy("a", "h1", at(3), "")
				f.legacy("b", "h2", at(4), "")
				f.ended("a", "r1", at(2), true)
				f.events(f.started("a", "r2"), 1, 2, 16)
				f.migrate()
			},
			queries: []query{{"", "", "h2@" + ts(at(4))}, {"", "a", "h1@" + ts(at(3))}, {"h1", "", "h1@" + ts(at(3))}, {"r1", "", "r1@" + ts(at(2))}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMetricsFixture(t)
			tc.build(f)
			for _, q := range tc.queries {
				check(t, f.store, q.runID, q.source, q.want)
			}
		})
	}
}

// TestQueryLatestMetrics_ClockStep holds the boundary of the clock step: a
// metrics record committed exactly one step before the latest end is read,
// and one committed a nanosecond earlier than that is not, even when its ts
// is later than that end (CONTRACT_CLI.md §stats metrics).
func TestQueryLatestMetrics_ClockStep(t *testing.T) {
	t.Parallel()
	checkMetricsClockStep(t, checkLatest(QueryLatestMetrics))
}

// checkMetricsClockStep holds check to the boundary that
// TestQueryLatestMetrics_ClockStep states.
func checkMetricsClockStep(t *testing.T, check oracleCheck) {
	t.Helper()
	for _, tc := range []struct {
		name  string
		after time.Duration // of the end after the record's commit
		read  bool
	}{
		// The contract's hour, not clockStep, so that the test holds the code to it.
		{"one hour after the commit", time.Hour, true},
		{"just over one hour after the commit", time.Hour + time.Nanosecond, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMetricsFixture(t)
			late := time.Now().Add(48 * time.Hour).Truncate(time.Second)
			snap := f.legacy("a", "h1", late, "")
			end := snap.CreatedAt.Add(tc.after)
			f.ended("a", "r1", end, true)
			want := "r1@" + ts(end)
			if tc.read {
				want = "h1@" + ts(late)
			}
			check(t, f.store, "", "", want)
		})
	}
}

// TestQueryLatestMetrics_UnreadableRecordFails holds the query to failing,
// not skipping, when a record that may be the latest cannot be read.
func TestQueryLatestMetrics_UnreadableRecordFails(t *testing.T) {
	t.Parallel()
	checkUnreadableRecordFails(t, QueryLatestMetrics)
}

// checkUnreadableRecordFails holds query to the failures that
// TestQueryLatestMetrics_UnreadableRecordFails states.
func checkUnreadableRecordFails(t *testing.T, query metricsQuery) {
	t.Helper()
	f := newMetricsFixture(t)
	f.ended("a", "r1", at(1), true)
	f.ended("a", "r2", at(2), true)
	h1 := f.legacy("b", "h1", at(0.5), "")
	// A healthy head after h1 opens the dataset, so a failure of h1's manifest
	// can come only from enumerating the snapshots.
	f.events(f.started("c", "c1"), 1, 1, 16)
	if got := latestOf(t, query, f.store, "", "b"); got != "h1@"+ts(at(0.5)) {
		t.Fatalf("without a failure: latest = %s", got)
	}
	r1End := RunRecordDir(Config{Dataset: "quarry", Source: "a", Category: "cat", Day: fixtureDay, RunID: "r1"}) + EndRecordName
	h1Segment := "/segments/" + string(h1.ID) + "/"
	for _, tc := range []struct {
		name          string
		fail          func(key string) bool
		runID, source string
	}{
		{"an earlier run's end record", func(k string) bool { return k == r1End }, "", ""},
		{"a named run's end record", func(k string) bool { return k == r1End }, "r1", ""},
		{"a metrics record's data object", func(k string) bool { return keyClass(k) == classData }, "", "b"},
		{"an older metrics snapshot's manifest", func(k string) bool {
			return keyClass(k) == classManifest && strings.Contains(k, h1Segment)
		}, "", "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMetricsMeter(f.store)
			m.fail = tc.fail
			_, err := query(t.Context(), lode.Use[lode.RangeStore](m), "quarry", tc.runID, tc.source)
			if !errors.Is(err, errInjected) {
				t.Errorf("err = %v, want the read failure", err)
			}
		})
	}
}

// costShape is one dataset of the request measurements. All of it is
// synthetic and in memory.
type costShape struct {
	ended     int // runs of source "m" with an end record that has metrics
	legacy    int // metrics records of source "h" that no run record represents
	unrelated int // event snapshots of one started run of source "u"
	eventSize int // bytes of payload of each event
	itemized  int // of the ended runs, those that commit one event snapshot each
}

// writeCostDataset writes shape into a fresh, index-complete dataset; it does
// not migrate one. Metrics records commit at the wall clock, and every end is
// placed more than a clock step later, so no unscoped query reads their data.
func writeCostDataset(tb testing.TB, shape costShape) *metricsFixture {
	tb.Helper()
	f := newMetricsFixture(tb)
	for i := range shape.legacy {
		f.legacy("h", fmt.Sprintf("h%04d", i), at(0), "")
	}
	if shape.unrelated > 0 {
		c := f.started("u", "u0000")
		for i := range shape.unrelated {
			f.events(c, 10*i+1, 10, shape.eventSize)
		}
	}
	base := time.Now().Add(2 * clockStep)
	for i := range shape.ended {
		runID := fmt.Sprintf("m%04d", i)
		c := f.started("m", runID)
		if i < shape.itemized {
			f.events(c, 1, 1, shape.eventSize)
		}
		f.endRecord(c, runID, base.Add(time.Duration(i)*time.Second), true)
	}
	return f
}

// costQueries are the queries the API supports: by run ID, by source, and
// unscoped.
var costQueries = []struct{ name, runID, source string }{
	{"run=modern", "m0000", ""},
	{"run=historical", "h0000", ""},
	{"source=modern", "", "m"},
	{"source=historical", "", "h"},
	{"unscoped", "", ""},
}

// measureQuery returns the calls of one query, which may find no metrics.
func measureQuery(tb testing.TB, query metricsQuery, f *metricsFixture, runID, source string) metricsCost {
	tb.Helper()
	m := newMetricsMeter(f.store)
	if _, err := query(tb.Context(), lode.Use[lode.RangeStore](m), "quarry", runID, source); err != nil && !errors.Is(err, ErrNoMetricsFound) {
		tb.Fatal(err)
	}
	return m.take()
}

// TestQueryLatestMetricsCost holds the store calls of each query to its
// formula on synthetic in-memory datasets, varying ended runs (R), metrics
// records without run records (L), unrelated event snapshots (U), and event
// size apart. S = L + U is the snapshots in the dataset.
func TestQueryLatestMetricsCost(t *testing.T) {
	t.Parallel()
	type want struct{ runList, runKeys, runGet, manifestList, manifestGet, dataGet int64 }
	formula := func(q string, s costShape) want {
		r, l, u := int64(s.ended), int64(s.legacy), int64(s.unrelated)
		// An ended run lists a start and an end record; the started run of
		// source "u" lists its start record alone.
		keys := 2*r + min(u, 1)
		switch q {
		case "run=modern":
			return want{1, keys, 1, 0, 1, 0}
		case "run=historical":
			return want{1, keys, 0, 1, 1 + l + u + 1, 1}
		case "source=modern":
			return want{1, 2 * r, r, 1, 1 + l + u, 0}
		case "source=historical":
			return want{1, 0, 0, 1, 1 + l + u + l, l}
		default:
			return want{1, keys, r, 1, 1 + l + u, 0}
		}
	}
	shapes := []costShape{
		{ended: 4, legacy: 4, unrelated: 4, eventSize: 16},
		{ended: 4, legacy: 4, unrelated: 32, eventSize: 16},
		{ended: 4, legacy: 4, unrelated: 32, eventSize: 4096},
		{ended: 4, legacy: 32, unrelated: 4, eventSize: 16},
		{ended: 32, legacy: 4, unrelated: 4, eventSize: 16},
	}
	for _, s := range shapes {
		f := writeCostDataset(t, s)
		for _, q := range costQueries {
			c := measureQuery(t, QueryLatestMetrics, f, q.runID, q.source)
			got := want{
				c.get("List", classRunRecord), c.Listed[classRunRecord], c.get("Get", classRunRecord),
				c.get("List", classManifest), c.get("Get", classManifest), c.get("Get", classData),
			}
			if w := formula(q.name, s); got != w {
				t.Errorf("%+v %s: calls %+v, want %+v (all calls %v)", s, q.name, got, w, c.Calls)
			}
			t.Logf("%+v %s: %v keys=%d pages(simulated)=%d read=%dB", s, q.name, sortedCalls(c.Calls), c.Keys, c.Pages, c.ReadBytes)
		}
	}
}

func sortedCalls(calls map[string]int64) string {
	var sb strings.Builder
	for _, k := range slices.Sorted(maps.Keys(calls)) {
		fmt.Fprintf(&sb, "%s=%d ", k, calls[k])
	}
	return sb.String()
}

// BenchmarkQueryLatestMetricsRequests reports, per query, the store calls of
// each class on synthetic in-memory datasets. The calls are logical calls at
// the store interface; pages are simulated as 1,000 listed keys. No S3
// request is made.
func BenchmarkQueryLatestMetricsRequests(b *testing.B) {
	for _, s := range []costShape{
		{ended: 16, legacy: 16, unrelated: 16, eventSize: 16},
		{ended: 16, legacy: 16, unrelated: 256, eventSize: 16},
		{ended: 16, legacy: 16, unrelated: 256, eventSize: 4096},
		{ended: 16, legacy: 256, unrelated: 16, eventSize: 16},
		{ended: 256, legacy: 16, unrelated: 16, eventSize: 16},
	} {
		f := writeCostDataset(b, s)
		for _, q := range costQueries {
			b.Run(fmt.Sprintf("R=%d/L=%d/U=%d/size=%d/%s", s.ended, s.legacy, s.unrelated, s.eventSize, q.name), func(b *testing.B) {
				var c metricsCost
				for b.Loop() {
					c = measureQuery(b, QueryLatestMetrics, f, q.runID, q.source)
				}
				b.ReportMetric(float64(c.get("List", classRunRecord)), "run-lists/op")
				b.ReportMetric(float64(c.Listed[classRunRecord]), "run-keys-listed/op")
				b.ReportMetric(float64(c.get("Get", classRunRecord)), "run-gets/op")
				b.ReportMetric(float64(c.get("List", classManifest)), "snapshot-lists/op")
				b.ReportMetric(float64(c.get("Get", classManifest)), "manifest-gets/op")
				b.ReportMetric(float64(c.get("Get", classData)), "data-gets/op")
				b.ReportMetric(float64(c.Keys), "keys-listed/op")
				b.ReportMetric(float64(c.Pages), "pages-simulated/op")
				b.ReportMetric(float64(c.ReadBytes), "bytes-read/op")
			})
		}
	}
}
