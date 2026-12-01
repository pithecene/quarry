package lode

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pithecene/lode/lode"
)

// selectiveLatestMetrics is a test-only prototype of QueryLatestMetrics with
// selective discovery of metrics snapshots. It reads end records as the
// query does. In place of ds.Snapshots(), it lists the dataset's partitions
// through Lode's public API and loads the manifests of the partitions that end
// in event_type=metrics alone, with RequireComplete. When IndexComplete
// reports false, or a listing yields lode.ErrIndexIncomplete, it falls back
// to ds.Snapshots(), so an unindexed dataset keeps the complete scan.
//
// Proposed semantic change, for the owner's decision: a manifest outside the
// metrics partitions is never loaded, so the query no longer fails when such a
// manifest cannot be read. Every manifest it does load is validated and fails
// the query when it cannot be read.
func selectiveLatestMetrics(ctx context.Context, factory lode.Factory[lode.RangeStore], dataset, runID, source string) (map[string]any, error) {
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
		snapshots, err := metricsCandidates(ctx, ds, filter)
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

// metricsCandidates returns the snapshots with metrics records that can
// match filter, in Lode's snapshot order: by creation time, then by ID.
func metricsCandidates(ctx context.Context, ds *lode.RecordView[lode.D], filter Config) ([]*lode.Snapshot, error) {
	complete, err := ds.IndexComplete(ctx)
	if err != nil {
		return nil, WrapReadError(err, "quarry/index")
	}
	if complete {
		snapshots, err := indexedMetricsSnapshots(ctx, ds, filter)
		if !errors.Is(err, lode.ErrIndexIncomplete) {
			return snapshots, err
		}
	}
	all, err := ds.Snapshots(ctx)
	if err != nil {
		return nil, WrapReadError(err, "quarry/snapshots")
	}
	return metricsSnapshots(all, filter), nil
}

// indexedMetricsSnapshots lists the partitions, narrowed to the source when
// filter names one, and loads the manifests of each metrics partition with
// RequireComplete. It returns lode.ErrIndexIncomplete unwrapped.
func indexedMetricsSnapshots(ctx context.Context, ds *lode.RecordView[lode.D], filter Config) ([]*lode.Snapshot, error) {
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
	slices.SortFunc(out, func(a, b *lode.Snapshot) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), strings.Compare(string(a.ID), string(b.ID)))
	})
	return metricsSnapshots(out, filter), nil
}

// isMetricsPartition reports whether a leaf partition path of Quarry's
// layout (source/category/day/run_id/event_type) holds metrics records that
// can match filter's run.
func isMetricsPartition(path string, filter Config) bool {
	segments := strings.Split(path, "/")
	return segments[len(segments)-1] == "event_type=metrics" &&
		(filter.RunID == "" || slices.Contains(segments, "run_id="+encode(filter.RunID)))
}

// TestSelectiveMetrics_Oracle holds the prototype to the results that the
// current query's tests state, not to its own output.
func TestSelectiveMetrics_Oracle(t *testing.T) {
	t.Parallel()
	t.Run("semantics", func(t *testing.T) { checkMetricsOracle(t, selectiveLatestMetrics) })
	t.Run("clock step", func(t *testing.T) { checkMetricsClockStep(t, selectiveLatestMetrics) })
	t.Run("unreadable records fail", func(t *testing.T) { checkUnreadableRecordFails(t, selectiveLatestMetrics) })
}

// TestSelectiveMetrics_UnrelatedManifest holds the proposed error semantics:
// on an index-complete dataset, an unreadable manifest of a snapshot outside
// the metrics partitions fails the current query and not the prototype; on an
// unmigrated dataset, the prototype falls back to the complete scan and fails
// as the current query does.
func TestSelectiveMetrics_UnrelatedManifest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		unindexed bool
		want      map[string]string // by query: the current query's result, then the prototype's
	}{
		{
			name: "index-complete",
			want: map[string]string{"current": "error", "selective": "h1@" + ts(at(3))},
		},
		{
			name:      "unmigrated: IndexComplete is false",
			unindexed: true,
			want:      map[string]string{"current": "error", "selective": "error"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMetricsFixture(t)
			f.ended("a", "r1", at(1), true)
			f.legacy("b", "h1", at(3), "")
			c := f.started("c", "c1")
			f.events(c, 1, 1, 16)
			// Snapshots of other runs follow, so the head is healthy.
			f.events(f.started("d", "d1"), 1, 1, 16)
			if tc.unindexed {
				f.unmigrated()
			}
			ds, _, _, err := openReadStore(t.Context(), "quarry", lode.Use(f.store))
			if err != nil {
				t.Fatal(err)
			}
			complete, err := ds.IndexComplete(t.Context())
			if err != nil || complete == tc.unindexed {
				t.Fatalf("IndexComplete = %v, %v", complete, err)
			}
			all, err := ds.Snapshots(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			// Run records are not snapshots: h1, then c1's events, then d1's.
			unrelated := "/segments/" + string(all[1].ID) + "/"
			m := newMetricsMeter(f.store)
			m.fail = func(k string) bool { return keyClass(k) == classManifest && strings.Contains(k, unrelated) }
			for _, q := range []struct {
				name  string
				query metricsQuery
			}{{"current", QueryLatestMetrics}, {"selective", selectiveLatestMetrics}} {
				for _, source := range []string{"", "b"} {
					if got := latestOf(t, q.query, m, "", source); got != tc.want[q.name] {
						t.Errorf("%s, source %q: latest = %s, want %s", q.name, source, got, tc.want[q.name])
					}
				}
			}
		})
	}
}

// TestSelectiveMetrics_IncompleteIndexFallback holds the prototype to the
// oracle on an unmigrated dataset, where it must load every manifest.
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
		if got := latestOf(t, selectiveLatestMetrics, f.store, q.runID, q.source); got != q.want {
			t.Errorf("run %q source %q: latest = %s, want %s", q.runID, q.source, got, q.want)
		}
	}
	current := measureQuery(t, QueryLatestMetrics, f, "", "")
	selective := measureQuery(t, selectiveLatestMetrics, f, "", "")
	if c, s := current.get("Get", classManifest), selective.get("Get", classManifest); s < c {
		t.Errorf("manifest Gets: selective %d below current %d; want the complete scan", s, c)
	}
}

// discoveryShapes vary unrelated history (U), historical metrics records (L),
// ended runs (R), and event partitions of the modern source apart.
var discoveryShapes = []costShape{
	{ended: 16, legacy: 16, unrelated: 16, eventSize: 16},
	{ended: 16, legacy: 16, unrelated: 256, eventSize: 16},
	{ended: 16, legacy: 256, unrelated: 16, eventSize: 16},
	{ended: 256, legacy: 16, unrelated: 16, eventSize: 16},
	{ended: 256, legacy: 16, unrelated: 16, eventSize: 16, itemized: 256},
}

// discoveryCost is one query's calls, in the columns the comparison reports.
type discoveryCost struct {
	Lists, Keys, Pages, Exists, RunGets, ManifestGets, DataGets, OtherGets int64
}

func toDiscoveryCost(c metricsCost) discoveryCost {
	d := discoveryCost{Keys: c.Keys, Pages: c.Pages}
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

// TestSelectiveMetricsCost compares both queries on the same fixtures. Their
// results agree, and the prototype's manifest Gets stay the same as unrelated
// history grows.
func TestSelectiveMetricsCost(t *testing.T) {
	t.Parallel()
	byShape := map[costShape]map[string]discoveryCost{}
	for _, s := range discoveryShapes {
		f := writeCostDataset(t, s)
		byShape[s] = map[string]discoveryCost{}
		for _, q := range costQueries {
			if c, p := latestOf(t, QueryLatestMetrics, f.store, q.runID, q.source), latestOf(t, selectiveLatestMetrics, f.store, q.runID, q.source); c != p {
				t.Errorf("%+v %s: selective %s, current %s", s, q.name, p, c)
			}
			current := toDiscoveryCost(measureQuery(t, QueryLatestMetrics, f, q.runID, q.source))
			selective := toDiscoveryCost(measureQuery(t, selectiveLatestMetrics, f, q.runID, q.source))
			byShape[s][q.name] = selective
			t.Logf("R=%d L=%d U=%d I=%d %s:\n  current   %+v\n  selective %+v", s.ended, s.legacy, s.unrelated, s.itemized, q.name, current, selective)
		}
	}
	few, many := byShape[discoveryShapes[0]], byShape[discoveryShapes[1]]
	for _, q := range costQueries {
		if few[q.name].ManifestGets != many[q.name].ManifestGets {
			t.Errorf("%s: selective manifest Gets %d at U=16, %d at U=256; want no growth", q.name, few[q.name].ManifestGets, many[q.name].ManifestGets)
		}
	}
}

// BenchmarkMetricsDiscoveryRequests reports, per query, the store calls of
// the current query and of the prototype on the same synthetic in-memory
// datasets, one at a time. Pages are simulated as 1,000 listed keys.
func BenchmarkMetricsDiscoveryRequests(b *testing.B) {
	for _, s := range discoveryShapes {
		f := writeCostDataset(b, s)
		for _, q := range costQueries {
			for _, impl := range []struct {
				name  string
				query metricsQuery
			}{{"current", QueryLatestMetrics}, {"selective", selectiveLatestMetrics}} {
				b.Run(fmt.Sprintf("R=%d/L=%d/U=%d/I=%d/%s/%s", s.ended, s.legacy, s.unrelated, s.itemized, q.name, impl.name), func(b *testing.B) {
					var c discoveryCost
					for b.Loop() {
						c = toDiscoveryCost(measureQuery(b, impl.query, f, q.runID, q.source))
					}
					b.ReportMetric(float64(c.Lists), "lists/op")
					b.ReportMetric(float64(c.Keys), "keys-listed/op")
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
