package lode

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pithecene/lode/lode"

	"github.com/pithecene/quarry/metrics"
)

// How selective discovery found its candidate snapshots.
const (
	pathIndexed     = "indexed"                                // metrics partitions alone
	pathNotComplete = "fallback: IndexComplete false"          // before any listing
	pathIncomplete  = "fallback: ErrIndexIncomplete"           // from a Manifests call
	pathRecheck     = "fallback: IndexComplete false at check" // after the listings
)

// discovery is one run of the selective discovery prototype, with what a
// test needs to see of it.
type discovery struct {
	noRecheck bool   // skip the check of IndexComplete after the listings
	path      string // how the run found its candidates
	leaves    int    // metrics partitions whose manifests the run listed
}

// selectiveLatestMetrics is a test-only prototype of QueryLatestMetrics with
// selective discovery of metrics snapshots. It reads end records as the
// query does. In place of ds.Snapshots(), it lists the dataset's partitions
// through Lode's public API and loads the manifests of the partitions that end
// in event_type=metrics alone, with RequireComplete. It then checks
// IndexComplete again. When IndexComplete reports false at either check, or a
// listing yields lode.ErrIndexIncomplete, it falls back to ds.Snapshots(), so
// an unindexed dataset keeps the complete scan.
//
// Proposed semantic change, for the owner's decision: a manifest that neither
// opening the dataset nor partition discovery loads is never read, so the
// query no longer fails when such a manifest cannot be read. Every manifest it
// does load is validated and fails the query when it cannot be read.
func selectiveLatestMetrics(ctx context.Context, factory lode.Factory[lode.RangeStore], dataset, runID, source string) (map[string]any, error) {
	return new(discovery).latest(ctx, factory, dataset, runID, source)
}

func (d *discovery) latest(ctx context.Context, factory lode.Factory[lode.RangeStore], dataset, runID, source string) (map[string]any, error) {
	filter := Config{Dataset: dataset, RunID: runID, Source: source}
	ds, store, ok, err := openReadStore(ctx, dataset, factory)
	if err != nil {
		return nil, WrapReadError(err, "datasets/"+dataset)
	}
	pick := latestPick{ended: map[string]bool{}}
	if err := pick.endRecords(ctx, store, filter); err != nil {
		return nil, err
	}
	if ok && (runID == "" || pick.record == nil) {
		snapshots, err := d.candidates(ctx, ds, filter)
		if err != nil {
			return nil, err
		}
		if err := pick.metricsRecords(ctx, ds, slices.Backward(snapshots), filter); err != nil {
			return nil, err
		}
	}
	if pick.record == nil {
		return nil, ErrNoMetricsFound
	}
	return pick.record, nil
}

// candidates returns the snapshots with metrics records that can match
// filter, in Lode's snapshot order: by creation time, then by ID.
func (d *discovery) candidates(ctx context.Context, ds *lode.RecordView[lode.D], filter Config) ([]*lode.Snapshot, error) {
	complete, err := ds.IndexComplete(ctx)
	if err != nil {
		return nil, WrapReadError(err, "quarry/index")
	}
	d.path = pathNotComplete
	if complete {
		snapshots, err := d.indexed(ctx, ds, filter)
		switch {
		case errors.Is(err, lode.ErrIndexIncomplete):
			d.path = pathIncomplete
		case err != nil:
			return nil, err
		default:
			// An older writer's append that completed after the first check,
			// and that no listing saw, leaves the index incomplete now.
			if !d.noRecheck {
				complete, err = ds.IndexComplete(ctx)
				if err != nil {
					return nil, WrapReadError(err, "quarry/index")
				}
			}
			if complete {
				d.path = pathIndexed
				return snapshots, nil
			}
			d.path = pathRecheck
		}
	}
	all, err := ds.Snapshots(ctx)
	if err != nil {
		return nil, WrapReadError(err, "quarry/snapshots")
	}
	return metricsSnapshots(all, filter), nil
}

// indexed lists the partitions, narrowed to the source when filter names
// one, and loads the manifests of each metrics partition with
// RequireComplete. It returns lode.ErrIndexIncomplete unwrapped.
func (d *discovery) indexed(ctx context.Context, ds *lode.RecordView[lode.D], filter Config) ([]*lode.Snapshot, error) {
	var prefix string
	if filter.Source != "" {
		prefix = "source=" + encode(filter.Source) + "/"
	}
	parts, err := ds.ListPartitions(ctx, lode.PartitionListOptions{Prefix: prefix})
	if err != nil {
		return nil, WrapReadError(err, "quarry/partitions/"+prefix)
	}
	var out []*lode.Snapshot
	seen := map[lode.SnapshotID]bool{}
	for _, part := range parts {
		if !isMetricsPartition(part.String(), filter) {
			continue
		}
		d.leaves++
		for loaded, err := range ds.Manifests(ctx, part, lode.ManifestListOptions{Prefetch: listPrefetch, RequireComplete: true}) {
			if errors.Is(err, lode.ErrIndexIncomplete) {
				return nil, err
			}
			if err != nil {
				return nil, WrapReadError(err, "quarry/partitions/"+part.String())
			}
			if !seen[loaded.Ref.ID] {
				seen[loaded.Ref.ID] = true
				out = append(out, &lode.Snapshot{ID: loaded.Ref.ID, Manifest: loaded.Manifest})
			}
		}
	}
	slices.SortFunc(out, snapshotOrder)
	return metricsSnapshots(out, filter), nil
}

// snapshotOrder is Lode's order of snapshots: by creation time, then by ID.
func snapshotOrder(a, b *lode.Snapshot) int {
	return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), strings.Compare(string(a.ID), string(b.ID)))
}

// isMetricsPartition reports whether a leaf partition path of Quarry's
// layout (source/category/day/run_id/event_type) holds metrics records that
// can match filter's run.
func isMetricsPartition(path string, filter Config) bool {
	segments := strings.Split(path, "/")
	return segments[len(segments)-1] == "event_type=metrics" &&
		(filter.RunID == "" || slices.Contains(segments, "run_id="+encode(filter.RunID)))
}

// latestPick keeps the latest metrics as QueryLatestMetrics selects them:
// first from end records, then from metrics records of runs without one.
type latestPick struct {
	record map[string]any
	at     time.Time
	ended  map[string]bool // runs whose end record holds metrics, by record directory
}

// endRecords offers the metrics of each end record of a started run that
// filter matches.
func (p *latestPick) endRecords(ctx context.Context, store lode.Store, filter Config) error {
	runs, err := endedRuns(ctx, store, filter)
	if err != nil {
		return err
	}
	return readEndMetrics(ctx, store, runs, p.endRecord)
}

// endRecord offers a run's end record metrics. Of two at one instant, the
// greater run ID is kept.
func (p *latestPick) endRecord(run Config, record map[string]any) error {
	p.ended[RunRecordDir(run)] = true
	at, err := metricsTime(record)
	if err != nil {
		return err
	}
	if p.record == nil || at.After(p.at) || at.Equal(p.at) && toString(record["run_id"]) > toString(p.record["run_id"]) {
		p.record, p.at = record, at
	}
	return nil
}

// metricsRecords offers the matching metrics records of snapshots, latest
// first, skipping a snapshot committed more than a clock step before the
// latest kept. A metrics record displaces nothing of its own instant.
func (p *latestPick) metricsRecords(ctx context.Context, ds *lode.RecordView[lode.D], snapshots iter.Seq2[int, *lode.Snapshot], filter Config) error {
	for _, snap := range snapshots {
		if p.record != nil && snap.CreatedAt.Add(clockStep).Before(p.at) {
			continue
		}
		records, err := ds.Read(ctx, snap.ID)
		if err != nil {
			return WrapReadError(err, "quarry/snapshot/"+string(snap.ID))
		}
		for _, record := range records {
			if !matchesMetricsRecord(record, filter) || p.ended[RunRecordDir(recordRun(filter.Dataset, record))] {
				continue
			}
			at, err := metricsTime(record)
			if err != nil {
				return fmt.Errorf("quarry/snapshot/%s: %w", snap.ID, err)
			}
			if p.record == nil || at.After(p.at) {
				p.record, p.at = record, at
			}
		}
	}
	return nil
}

func metricsTime(record map[string]any) (time.Time, error) {
	at, err := time.Parse(time.RFC3339Nano, toString(record["ts"]))
	if err != nil {
		return at, fmt.Errorf("metrics of run %v: %w", record["run_id"], err)
	}
	return at, nil
}

// recordRun names the run a metrics record's fields name.
func recordRun(dataset string, record lode.D) Config {
	field := func(k string) string { return toString(record[k]) }
	return Config{Dataset: dataset, Source: field("source"), Category: field("category"), Day: field("day"), RunID: field("run_id")}
}

// unindexedAppend commits a metrics record as a format 1.2.0 writer leaves
// it between its commit and its partition copy: a canonical manifest at the
// head, with no partition reference and no partition copy.
func (f *metricsFixture) unindexedAppend(source, runID string, ts time.Time) *lode.Snapshot {
	f.tb.Helper()
	snap := f.legacy(source, runID, ts, "")
	f.downgrade("datasets/quarry/segments/"+string(snap.ID)+"/manifest.json", nil)
	keys, err := f.store.List(f.tb.Context(), "datasets/quarry/partitions/")
	if err != nil {
		f.tb.Fatal(err)
	}
	for _, key := range keys {
		if strings.HasSuffix(key, "/segments/"+string(snap.ID)+"/reference") {
			f.remove(key)
		}
	}
	return snap
}

// snapshotsOf returns the dataset's snapshots in Lode's order.
func (f *metricsFixture) snapshotsOf() []*lode.Snapshot {
	f.tb.Helper()
	ds, _, _, err := openReadStore(f.tb.Context(), "quarry", lode.Use(f.store))
	if err != nil {
		f.tb.Fatal(err)
	}
	all, err := ds.Snapshots(f.tb.Context())
	if err != nil {
		f.tb.Fatal(err)
	}
	return all
}

// manifestsOf matches every manifest key of a snapshot: its canonical
// manifest, its partition references, and its partition manifest copies.
func manifestsOf(id lode.SnapshotID) func(key string) bool {
	return func(key string) bool {
		return keyClass(key) == classManifest && strings.Contains(key, "/segments/"+string(id)+"/")
	}
}

// checkSelective is the resultCheck that holds the prototype to want and to
// the current query's result on the same dataset: the same record, field by
// field, or the same error.
func checkSelective(t *testing.T, store lode.RangeStore, runID, source, want string) {
	t.Helper()
	current, currentErr := QueryLatestMetrics(t.Context(), lode.Use(store), "quarry", runID, source)
	selective, selectiveErr := selectiveLatestMetrics(t.Context(), lode.Use(store), "quarry", runID, source)
	if got := outcome(selective, selectiveErr); got != want {
		t.Errorf("run %q source %q: latest = %s, want %s", runID, source, got, want)
	}
	if !reflect.DeepEqual(selective, current) || fmt.Sprint(selectiveErr) != fmt.Sprint(currentErr) {
		t.Errorf("run %q source %q: selective %v, %v; current %v, %v", runID, source, selective, selectiveErr, current, currentErr)
	}
}

// TestSelectiveMetrics_Semantics holds the prototype to the results that the
// current query's tests state, not to its own output, and to the current
// query's whole record or error on each fixture.
func TestSelectiveMetrics_Semantics(t *testing.T) {
	t.Parallel()
	t.Run("semantics", func(t *testing.T) { checkMetricsSemantics(t, checkSelective) })
	t.Run("clock step", func(t *testing.T) { checkMetricsClockStep(t, checkSelective) })
	t.Run("unreadable records fail", func(t *testing.T) { checkUnreadableRecordFails(t, selectiveLatestMetrics) })
}

// TestSelectiveMetrics_SnapshotOrder holds the prototype's sort to Lode's
// order with IDs the test chooses: creation time first, then the greater ID
// later, whatever order the snapshots arrive in.
func TestSelectiveMetrics_SnapshotOrder(t *testing.T) {
	t.Parallel()
	same := at(2)
	snap := func(id string, created time.Time) *lode.Snapshot {
		return &lode.Snapshot{ID: lode.SnapshotID(id), Manifest: &lode.Manifest{CreatedAt: created}}
	}
	// The equal-time pair arrives in descending ID order, and the earliest
	// snapshot has the greatest ID, so neither key alone gives the order.
	got := []*lode.Snapshot{snap("300-c", same), snap("200-b", same), snap("900-z", same.Add(-time.Second))}
	slices.SortFunc(got, snapshotOrder)
	var ids []lode.SnapshotID
	for _, s := range got {
		ids = append(ids, s.ID)
	}
	if want := []lode.SnapshotID{"900-z", "200-b", "300-c"}; !slices.Equal(ids, want) {
		t.Errorf("order %v, want %v", ids, want)
	}
}

// TestSelectiveMetrics_SnapshotIDTie holds both queries, end to end, to
// Lode's order of two metrics snapshots with one creation time and one ts:
// the greater snapshot ID is the later. Lode takes IDs from the wall clock
// and offers no clock to inject (CONTRACT_CORE.md §Snapshot ID), so the
// expected winner comes from the IDs it generated. When the clock runs
// forward, the partitions sort opposite to the IDs (run_id=a2 before
// run_id=z1), so the order comes from the sort alone.
func TestSelectiveMetrics_SnapshotIDTie(t *testing.T) {
	t.Parallel()
	for _, migrated := range []bool{true, false} {
		t.Run(fmt.Sprintf("migrated=%v", migrated), func(t *testing.T) {
			f := newMetricsFixture(t)
			first := f.legacy("a", "z1", at(2), "")
			second := f.legacy("a", "a2", at(2), "")
			want := "a2@" + ts(at(2))
			if first.ID > second.ID {
				want = "z1@" + ts(at(2))
				t.Logf("snapshot IDs %s, %s run backward; the partitions sort as the IDs do", first.ID, second.ID)
			}
			created := first.CreatedAt.UTC().Format(time.RFC3339Nano)
			sameTime := func(m map[string]any) { m["created_at"] = created }
			if migrated {
				f.migrateWith(sameTime)
			} else {
				f.unmigratedWith(sameTime)
			}
			byID := map[lode.SnapshotID]time.Time{}
			for _, snap := range f.snapshotsOf() {
				byID[snap.ID] = snap.CreatedAt
			}
			if !byID[first.ID].Equal(byID[second.ID]) {
				t.Fatalf("CreatedAt %v, %v: want equal", byID[first.ID], byID[second.ID])
			}
			for _, source := range []string{"", "a"} {
				checkSelective(t, f.store, "", source, want)
			}
		})
	}
}

// TestSelectiveMetrics_ModernOnlyDiscovery holds the prototype on a
// modern-only history with event snapshots: it lists the partitions, finds
// no metrics partition, loads no manifest beyond the head, and answers by the
// end records.
func TestSelectiveMetrics_ModernOnlyDiscovery(t *testing.T) {
	t.Parallel()
	f := newMetricsFixture(t)
	f.ended("a", "r1", at(1), true)
	c := f.started("a", "r2")
	f.events(c, 1, 2, 16)
	f.endRecord(c, "r2", at(2), true)
	m := newMetricsMeter(f.store)
	d := new(discovery)
	record, err := d.latest(t.Context(), lode.Use[lode.RangeStore](m), "quarry", "", "")
	cost := m.take()
	if got := outcome(record, err); got != "r2@"+ts(at(2)) {
		t.Errorf("latest = %s", got)
	}
	if d.path != pathIndexed || d.leaves != 0 {
		t.Errorf("path %q, %d metrics partitions; want %q, 0", d.path, d.leaves, pathIndexed)
	}
	if lists, manifests := cost.get("List", classOther), cost.get("Get", classManifest); lists != 1 || manifests != 1 {
		t.Errorf("dataset listings %d, manifest Gets %d; want 1 and 1 (all calls %v)", lists, manifests, cost.Calls)
	}
}

// unreadableFixture builds a dataset and names the manifest whose reads fail.
type unreadableFixture func(f *metricsFixture) func(key string) bool

// otherRunsFixture holds an end of source a at 1h, a metrics record of
// source b at 3h, and event snapshots of runs c1 and then d1 after them.
func otherRunsFixture(f *metricsFixture) (h1, c1, d1 *lode.Snapshot) {
	f.ended("a", "r1", at(1), true)
	h1 = f.legacy("b", "h1", at(3), "")
	f.events(f.started("c", "c1"), 1, 1, 16)
	f.events(f.started("d", "d1"), 1, 1, 16)
	all := f.snapshotsOf()
	return h1, all[len(all)-2], all[len(all)-1]
}

// TestSelectiveMetrics_UnreadableManifests holds the proposed error
// semantics against the current query. An unreadable manifest that the
// prototype never loads leaves it answering; one it loads fails it: the head,
// which opening the dataset reads; a canonical-only manifest, which an
// unscoped ListPartitions loads to find its partitions; and a metrics
// manifest, even when the clock step skips its data. An unmigrated dataset
// keeps the complete scan, so the prototype fails as the current query does.
func TestSelectiveMetrics_UnreadableManifests(t *testing.T) {
	t.Parallel()
	h1At := "h1@" + ts(at(3))
	type query struct{ source, current, selective string }
	for _, tc := range []struct {
		name    string
		build   unreadableFixture
		queries []query
		noData  bool // no data object is read
	}{
		{
			name:    "an older event snapshot of another run, index-complete",
			build:   func(f *metricsFixture) func(string) bool { _, c1, _ := otherRunsFixture(f); return manifestsOf(c1.ID) },
			queries: []query{{"", "error(read)", h1At}, {"b", "error(read)", h1At}},
		},
		{
			name: "an older event snapshot of another run, unmigrated",
			build: func(f *metricsFixture) func(string) bool {
				_, c1, _ := otherRunsFixture(f)
				f.unmigrated()
				return manifestsOf(c1.ID)
			},
			queries: []query{{"", "error(read)", "error(read)"}, {"b", "error(read)", "error(read)"}},
		},
		{
			name:    "the head, index-complete",
			build:   func(f *metricsFixture) func(string) bool { _, _, d1 := otherRunsFixture(f); return manifestsOf(d1.ID) },
			queries: []query{{"", "error(read)", "error(read)"}, {"b", "error(read)", "error(read)"}},
		},
		{
			name: "the head, unmigrated",
			build: func(f *metricsFixture) func(string) bool {
				_, _, d1 := otherRunsFixture(f)
				f.unmigrated()
				return manifestsOf(d1.ID)
			},
			queries: []query{{"", "error(read)", "error(read)"}, {"b", "error(read)", "error(read)"}},
		},
		{
			name: "the migration's canonical-only activation snapshot",
			build: func(f *metricsFixture) func(string) bool {
				otherRunsFixture(f)
				f.migrate()
				f.events(f.started("e", "e1"), 1, 1, 16)
				for _, snap := range f.snapshotsOf() {
					if len(snap.Objects) == 0 {
						return manifestsOf(snap.ID)
					}
				}
				f.tb.Fatal("no activation snapshot")
				return nil
			},
			queries: []query{{"", "error(read)", "error(read)"}, {"b", "error(read)", h1At}},
		},
		{
			name: "a metrics manifest whose data the clock step skips, index-complete",
			build: func(f *metricsFixture) func(string) bool {
				h1 := f.legacy("b", "h1", at(0), "")
				f.ended("a", "r1", h1.CreatedAt.Add(3*clockStep), true)
				f.events(f.started("c", "c1"), 1, 1, 16)
				return manifestsOf(h1.ID)
			},
			queries: []query{{"", "error(read)", "error(read)"}},
			noData:  true,
		},
		{
			name: "a metrics manifest whose data the clock step skips, unmigrated",
			build: func(f *metricsFixture) func(string) bool {
				h1 := f.legacy("b", "h1", at(0), "")
				f.ended("a", "r1", h1.CreatedAt.Add(3*clockStep), true)
				f.events(f.started("c", "c1"), 1, 1, 16)
				f.unmigrated()
				return manifestsOf(h1.ID)
			},
			queries: []query{{"", "error(read)", "error(read)"}},
			noData:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMetricsFixture(t)
			fail := tc.build(f)
			m := newMetricsMeter(f.store)
			m.fail = fail
			for _, q := range tc.queries {
				for _, impl := range []struct {
					name  string
					query metricsQuery
					want  string
				}{{"current", QueryLatestMetrics, q.current}, {"selective", selectiveLatestMetrics, q.selective}} {
					if got := latestOf(t, impl.query, m, "", q.source); got != impl.want {
						t.Errorf("%s, source %q: latest = %s, want %s", impl.name, q.source, got, impl.want)
					}
					if data := m.take().get("Get", classData); tc.noData && data != 0 {
						t.Errorf("%s, source %q: %d data Gets, want none", impl.name, q.source, data)
					}
				}
			}
		})
	}
}

// TestSelectiveMetrics_ConcurrentUnindexedAppend commits an older writer's
// metrics record, unindexed, after the prototype's first IndexComplete and
// before its ListPartitions. A source-filtered listing then finds no metrics
// partition, so only the check after the listings sees the append; without
// that check the prototype misses a record committed before it listed. An
// unscoped listing loads the canonical-only manifest, so a Manifests call
// yields ErrIndexIncomplete in mid-query.
func TestSelectiveMetrics_ConcurrentUnindexedAppend(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		source    string
		noRecheck bool
		want      string
		path      string
	}{
		{"source-filtered, checked after listing", "b", false, "h9@" + ts(at(5)), pathRecheck},
		{"source-filtered, unchecked: misses the append", "b", true, "b0@" + ts(at(1)), pathIndexed},
		{"unscoped: ErrIndexIncomplete in mid-query", "", false, "h9@" + ts(at(5)), pathIncomplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMetricsFixture(t)
			f.ended("b", "b0", at(1), true)
			f.events(f.started("b", "b1"), 1, 1, 16)
			f.ended("a", "r1", at(2), true)
			f.events(f.started("a", "a1"), 1, 1, 16)
			m := newMetricsMeter(f.store)
			appended := false
			m.onList = func(prefix string) {
				// ListPartitions' listing is the first under the snapshots.
				if !appended && (prefix == "datasets/quarry/" || strings.HasPrefix(prefix, "datasets/quarry/partitions/")) {
					appended = true
					f.unindexedAppend("b", "h9", at(5))
				}
			}
			d := &discovery{noRecheck: tc.noRecheck}
			record, err := d.latest(t.Context(), lode.Use[lode.RangeStore](m), "quarry", "", tc.source)
			if !appended {
				t.Fatal("the append did not run")
			}
			if got := outcome(record, err); got != tc.want || d.path != tc.path {
				t.Errorf("latest = %s by %q, want %s by %q", got, d.path, tc.want, tc.path)
			}
			if f.indexComplete() {
				t.Error("IndexComplete after the append = true, want false")
			}
		})
	}
}

// TestSelectiveMetrics_MissingPartitionCopy shows why an unmigrated dataset
// needs the complete scan: a metrics snapshot whose partition copy is
// missing, with its canonical manifest in place, is absent from its
// partition's listing, and RequireComplete refuses that listing. The
// prototype falls back and still answers with it.
func TestSelectiveMetrics_MissingPartitionCopy(t *testing.T) {
	t.Parallel()
	f := newMetricsFixture(t)
	h1 := f.legacy("a", "h1", at(3), "")
	f.legacy("a", "h2", at(1), "")
	f.ended("a", "r1", at(2), true)
	f.unmigrated()
	keys, err := f.store.List(t.Context(), "datasets/quarry/partitions/")
	if err != nil {
		t.Fatal(err)
	}
	var copyKey string
	for _, key := range keys {
		if strings.HasSuffix(key, "/segments/"+string(h1.ID)+"/manifest.json") {
			copyKey = key
		}
	}
	dir, _, found := strings.Cut(copyKey, "/segments/")
	if !found {
		t.Fatalf("no partition copy of %s", h1.ID)
	}
	f.remove(copyKey)
	rel := strings.TrimPrefix(dir, "datasets/quarry/partitions/")
	part, err := lode.ParsePartitionPath(rel)
	if err != nil {
		t.Fatal(err)
	}
	ds, _, _, err := openReadStore(t.Context(), "quarry", lode.Use(f.store))
	if err != nil {
		t.Fatal(err)
	}
	for loaded, err := range ds.Manifests(t.Context(), part, lode.ManifestListOptions{}) {
		t.Errorf("unchecked listing of %s yielded %v, %v; want nothing", rel, loaded.Ref.ID, err)
	}
	var yields []error
	for _, err := range ds.Manifests(t.Context(), part, lode.ManifestListOptions{RequireComplete: true}) {
		yields = append(yields, err)
	}
	if len(yields) != 1 || !errors.Is(yields[0], lode.ErrIndexIncomplete) {
		t.Errorf("RequireComplete listing yielded %v, want ErrIndexIncomplete alone", yields)
	}
	d := new(discovery)
	record, err := d.latest(t.Context(), lode.Use(f.store), "quarry", "", "")
	if got := outcome(record, err); got != "h1@"+ts(at(3)) || d.path != pathNotComplete {
		t.Errorf("latest = %s by %q, want h1 by %q", got, d.path, pathNotComplete)
	}
	checkSelective(t, f.store, "", "a", "h1@"+ts(at(3)))
}

// TestSelectiveMetrics_IncompleteIndexFallback builds the data of the
// semantics case "migrated index-complete: metrics records that no run record
// represents" without migrating it, so IndexComplete reports false. It holds
// the prototype to that case's four results and to the current query's
// records, and requires the complete scan.
func TestSelectiveMetrics_IncompleteIndexFallback(t *testing.T) {
	t.Parallel()
	f := newMetricsFixture(t)
	f.legacy("a", "h1", at(3), "")
	f.legacy("b", "h2", at(4), "")
	f.ended("a", "r1", at(2), true)
	f.events(f.started("a", "r2"), 1, 2, 16)
	f.unmigrated()
	for _, q := range []struct{ runID, source, want string }{
		{"", "", "h2@" + ts(at(4))}, {"", "a", "h1@" + ts(at(3))}, {"h1", "", "h1@" + ts(at(3))}, {"r1", "", "r1@" + ts(at(2))},
	} {
		checkSelective(t, f.store, q.runID, q.source, q.want)
	}
	d := new(discovery)
	if _, err := d.latest(t.Context(), lode.Use(f.store), "quarry", "", ""); err != nil || d.path != pathNotComplete {
		t.Errorf("path %q, %v; want %q", d.path, err, pathNotComplete)
	}
}

// TestSelectiveMetrics_MixedSnapshot holds a snapshot whose metrics record
// and other record differ in a filtered field: the source, or the run ID.
// The current query matches the metrics predicate and each filter's
// predicate against any of a snapshot's objects, not the same one, so a
// query of the other record's source or run reads that snapshot and then
// drops its records. The prototype requires both on one metrics partition,
// finds none, and never reads it. The answers agree; the prototype saves the
// snapshot's read (its object Gets, its manifest reload and its pointer
// read), which checkIndexedCost counts; and an unreadable data object of that
// snapshot fails the current query alone.
func TestSelectiveMetrics_MixedSnapshot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		field, value  string // of the other record
		runID, source string // of the query
		want          string
		probes        int64 // partitions under the source prefix
	}{
		{"another source", "source", "b", "", "b", "b0@" + ts(at(1)), 1},
		{"another run", "run_id", "h2", "h2", "", "none", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMetricsFixture(t)
			f.ended("b", "b0", at(1), true)
			c := f.client("a", "h1")
			record := toMetricsRecordMap(metrics.Snapshot{RunID: "h1", Policy: "strict"}, c.config, at(3))
			other := maps.Clone(record)
			other[tc.field], other["record_kind"], other["event_type"] = tc.value, RecordKindEvent, "item"
			snap, err := c.dataset.Write(t.Context(), lode.R(record, other), c.snapshotMetadata())
			if err != nil {
				t.Fatal(err)
			}
			checkSelective(t, f.store, "", "a", "h1@"+ts(at(3)))
			checkSelective(t, f.store, tc.runID, tc.source, tc.want)
			current := toDiscoveryCost(measureOutcome(t, QueryLatestMetrics, f, tc.runID, tc.source, tc.want))
			selective := toDiscoveryCost(measureOutcome(t, selectiveLatestMetrics, f, tc.runID, tc.source, tc.want))
			checkIndexedCost(t, tc.name, current, selective, costTerms{
				snapshots: 1, q: tc.probes, skippedReads: 1, skippedObjects: int64(len(snap.Objects)),
			})
			m := newMetricsMeter(f.store)
			m.fail = func(key string) bool { return keyClass(key) == classData && strings.Contains(key, string(snap.ID)) }
			if got := latestOf(t, QueryLatestMetrics, m, tc.runID, tc.source); got != "error(read)" {
				t.Errorf("current with the data unreadable: latest = %s, want error(read)", got)
			}
			if got := latestOf(t, selectiveLatestMetrics, m, tc.runID, tc.source); got != tc.want {
				t.Errorf("selective with the data unreadable: latest = %s, want %s", got, tc.want)
			}
		})
	}
}

// measureOutcome returns the calls of one query, which must have the outcome
// want as latestOf names it, a record or none.
func measureOutcome(tb testing.TB, query metricsQuery, f *metricsFixture, runID, source, want string) metricsCost {
	tb.Helper()
	m := newMetricsMeter(f.store)
	if got := latestOf(tb, query, m, runID, source); got != want {
		tb.Fatalf("run %q source %q: latest = %s, want %s", runID, source, got, want)
	}
	return m.take()
}

// discoveryShapes vary unrelated history (U), historical metrics records (L),
// ended runs (R), and event partitions of the modern source (I) apart.
var discoveryShapes = []costShape{
	{ended: 16, legacy: 16, unrelated: 16, eventSize: 16},
	{ended: 16, legacy: 16, unrelated: 256, eventSize: 16},
	{ended: 16, legacy: 256, unrelated: 16, eventSize: 16},
	{ended: 256, legacy: 16, unrelated: 16, eventSize: 16},
	{ended: 256, legacy: 16, unrelated: 16, eventSize: 16, itemized: 256},
}

// discoveryCost is one query's calls, in the columns the comparison reports.
type discoveryCost struct {
	Lists, Keys, MaxList, Pages, Exists, RunGets, ManifestGets, DataGets, OtherGets int64
}

// Requests is the query's simulated requests: a page per 1,000 listed keys
// of each List, and each Exists and Get.
func (d discoveryCost) Requests() int64 {
	return d.Pages + d.Exists + d.RunGets + d.ManifestGets + d.DataGets + d.OtherGets
}

func toDiscoveryCost(c metricsCost) discoveryCost {
	d := discoveryCost{Keys: c.Keys, MaxList: c.MaxList, Pages: c.Pages}
	for call, n := range c.Calls {
		op, class, _ := strings.Cut(call, " ")
		switch {
		case op == "List":
			d.Lists += n
		case op == "Exists":
			d.Exists += n
		case class == classRunRecord:
			d.RunGets += n
		case class == classManifest:
			d.ManifestGets += n
		case class == classData:
			d.DataGets += n
		default:
			d.OtherGets += n
		}
	}
	return d
}

// discoveryLayouts are the layouts the comparison measures: a fresh
// index-complete dataset, and the same history left as a format 1.2.0 writer
// leaves it, where the prototype falls back.
var discoveryLayouts = []struct {
	name    string
	prepare func(f *metricsFixture)
}{
	{"fresh", func(*metricsFixture) {}},
	{"unmigrated", (*metricsFixture).unmigrated},
}

// TestSelectiveMetricsCost compares both queries on the same fixtures. Their
// results agree; on fresh datasets the prototype's manifest Gets stay the
// same as unrelated history grows, and each call class differs from the
// current query's by checkIndexedCost's formula; on unmigrated datasets the
// fallback makes the current query's calls plus its IndexComplete.
func TestSelectiveMetricsCost(t *testing.T) {
	t.Parallel()
	fresh := map[costShape]map[string]discoveryCost{}
	for _, layout := range discoveryLayouts {
		for _, s := range discoveryShapes {
			f := writeCostDataset(t, s)
			layout.prepare(f)
			if layout.name == "fresh" {
				fresh[s] = map[string]discoveryCost{}
			}
			for _, q := range costQueries {
				checkSelective(t, f.store, q.runID, q.source, latestOf(t, QueryLatestMetrics, f.store, q.runID, q.source))
				current := toDiscoveryCost(measureQuery(t, QueryLatestMetrics, f, q.runID, q.source))
				selective := toDiscoveryCost(measureQuery(t, selectiveLatestMetrics, f, q.runID, q.source))
				if layout.name == "fresh" {
					fresh[s][q.name] = selective
				}
				switch {
				case q.runID == "m0000": // the end record answers; nothing is discovered
					if selective != current || selective.ManifestGets != 1 {
						t.Errorf("%s %+v %s: selective %+v, current %+v; want equal, with the head's manifest Get alone", layout.name, s, q.name, selective, current)
					}
				case layout.name == "fresh":
					checkIndexedCost(t, fmt.Sprintf("fresh %+v %s", s, q.name), current, selective, shapeTerms(s, q.name))
				default:
					checkFallbackCost(t, s, q.name, current, selective)
				}
				t.Logf("%s R=%d L=%d U=%d I=%d %s:\n  current   %+v requests=%d\n  selective %+v requests=%d",
					layout.name, s.ended, s.legacy, s.unrelated, s.itemized, q.name, current, current.Requests(), selective, selective.Requests())
			}
		}
	}
	few, many := fresh[discoveryShapes[0]], fresh[discoveryShapes[1]]
	for _, q := range costQueries {
		if few[q.name].ManifestGets != many[q.name].ManifestGets {
			t.Errorf("%s: selective manifest Gets %d at U=16, %d at U=256; want no growth", q.name, few[q.name].ManifestGets, many[q.name].ManifestGets)
		}
	}
}

// costTerms are the terms by which the prototype's calls differ from the
// current query's on an index-complete dataset whose head pointer names a
// live head the view has confirmed complete.
type costTerms struct {
	snapshots      int64 // S: snapshots in the dataset
	p              int64 // P: metrics partitions listed
	m              int64 // M: manifests those listings yield
	q              int64 // Q: Exists probes of a source-prefixed ListPartitions
	skippedReads   int64 // snapshots the current query reads and the prototype skips
	skippedObjects int64 // their data objects
}

// shapeTerms are the terms of a query on a writeCostDataset shape, where
// every snapshot lies in one partition and every newest reference is live.
func shapeTerms(s costShape, query string) costTerms {
	k := costTerms{snapshots: int64(s.legacy + s.unrelated + s.itemized)}
	switch query {
	case "run=historical":
		k.p, k.m = 1, 1
	case "source=modern":
		k.q = int64(s.itemized)
	case "source=historical":
		k.p, k.m, k.q = int64(s.legacy), int64(s.legacy), int64(s.legacy)
	case "unscoped":
		k.p, k.m = int64(s.legacy), int64(s.legacy)
	}
	return k
}

// checkIndexedCost holds the prototype to the current query's calls with
// these changes: P more Lists (and the dataset-wide listing in place of the
// segments listing); S - M fewer manifest Gets; Q more Exists; P + 1 more
// metadata Gets, one per Manifests call and one for the check after the
// listings; and, for each snapshot read it skips, one manifest Get and one
// pointer Get fewer, with one data Get fewer per object. Pages differ by
// the leaf listings and the pages the two listings differ by; the log
// reports them.
func checkIndexedCost(t *testing.T, label string, current, selective discoveryCost, k costTerms) {
	t.Helper()
	want := current
	want.Lists += k.p
	want.ManifestGets -= k.snapshots - k.m + k.skippedReads
	want.Exists += k.q
	want.OtherGets += k.p + 1 - k.skippedReads
	want.DataGets -= k.skippedObjects
	want.Keys, want.MaxList, want.Pages = selective.Keys, selective.MaxList, selective.Pages
	if selective != want {
		t.Errorf("%s: selective %+v, want %+v", label, selective, want)
	}
}

// checkFallbackCost holds the prototype's fallback to the current query's
// calls, plus the two metadata Gets and two Exists of its IndexComplete on an
// unmigrated dataset.
func checkFallbackCost(t *testing.T, s costShape, query string, current, selective discoveryCost) {
	t.Helper()
	want := current
	want.OtherGets += 2
	want.Exists += 2
	if selective != want {
		t.Errorf("unmigrated %+v %s: selective %+v, want %+v", s, query, selective, want)
	}
}

// BenchmarkMetricsDiscoveryRequests reports, per query, the store calls of
// the current query and of the prototype on the same synthetic in-memory
// datasets, one query at a time. Pages are simulated as 1,000 listed keys.
func BenchmarkMetricsDiscoveryRequests(b *testing.B) {
	for _, layout := range discoveryLayouts {
		for _, s := range discoveryShapes {
			f := writeCostDataset(b, s)
			layout.prepare(f)
			for _, q := range costQueries {
				for _, impl := range []struct {
					name  string
					query metricsQuery
				}{{"current", QueryLatestMetrics}, {"selective", selectiveLatestMetrics}} {
					name := fmt.Sprintf("%s/R=%d/L=%d/U=%d/I=%d/%s/%s", layout.name, s.ended, s.legacy, s.unrelated, s.itemized, q.name, impl.name)
					b.Run(name, func(b *testing.B) {
						var c discoveryCost
						for b.Loop() {
							c = toDiscoveryCost(measureQuery(b, impl.query, f, q.runID, q.source))
						}
						b.ReportMetric(float64(c.Requests()), "requests/op")
						b.ReportMetric(float64(c.Lists), "lists/op")
						b.ReportMetric(float64(c.Keys), "keys-listed/op")
						b.ReportMetric(float64(c.MaxList), "largest-list/op")
						b.ReportMetric(float64(c.Pages), "pages-simulated/op")
						b.ReportMetric(float64(c.Exists), "exists/op")
						b.ReportMetric(float64(c.RunGets), "run-gets/op")
						b.ReportMetric(float64(c.ManifestGets), "manifest-gets/op")
						b.ReportMetric(float64(c.DataGets), "data-gets/op")
						b.ReportMetric(float64(c.OtherGets), "other-gets/op")
					})
				}
			}
		}
	}
}
