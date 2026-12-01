package retention

import (
	"context"
	"errors"
	"io"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pithecene/lode/lode"

	qlode "github.com/pithecene/quarry/lode"
	"github.com/pithecene/quarry/reader"
)

// allStates selects every run on oldDay and none on recentDay.
func allStates() Policy {
	return Policy{Succeeded: dueAge, Failed: dueAge, Unterminated: dueAge}
}

// progressLog records progress events. Prune calls it from one goroutine;
// the race detector checks that claim.
type progressLog struct{ events []Progress }

func (l *progressLog) record(p Progress) { l.events = append(l.events, p) }

func (l *progressLog) phases(kind ProgressKind) []Phase {
	var out []Phase
	for _, e := range l.events {
		if e.Kind == kind {
			out = append(out, e.Phase)
		}
	}
	return out
}

func (l *progressLog) last() Progress { return l.events[len(l.events)-1] }

// checkProgress checks the invariants that every prune's events hold: counts
// never fall, phases run in order, and the one ProgressFinished comes last.
func checkProgress(t *testing.T, l *progressLog) {
	t.Helper()
	order := map[Phase]int{PhaseDiscovery: 0, PhaseRuns: 1, PhaseEndRecords: 2, PhaseSweep: 3}
	var prev Progress
	for i, e := range l.events {
		switch {
		case order[e.Phase] < order[prev.Phase]:
			t.Fatalf("event %d: phase %s after %s", i, e.Phase, prev.Phase)
		case e.Examined < prev.Examined, e.NotDue < prev.NotDue, e.Pruned < prev.Pruned, e.Kept < prev.Kept, e.Elapsed < prev.Elapsed:
			t.Fatalf("event %d: a count fell: %+v after %+v", i, e, prev)
		case e.Examined != e.Scanned+e.Missing, e.Scanned != e.NotDue+e.Pruned+e.Kept:
			t.Fatalf("event %d: counts do not add up: %+v", i, e)
		case e.Candidates != UnknownCandidates && e.Examined > e.Candidates:
			t.Fatalf("event %d: examined %d of %d candidates", i, e.Examined, e.Candidates)
		case e.Kind == ProgressFinished && i != len(l.events)-1:
			t.Fatalf("event %d: ProgressFinished is not last", i)
		}
		prev = e
	}
	if len(l.events) == 0 || l.last().Kind != ProgressFinished {
		t.Fatal("the prune reported no ProgressFinished")
	}
}

func assertCountsMatch(t *testing.T, e Progress, r Report) {
	t.Helper()
	got := [5]int{e.Scanned, e.NotDue, e.Pruned, e.Kept, e.OrphanEndRecords}
	want := [5]int{r.RunsScanned, r.NotDue, r.RunsPruned, r.RunsKept, r.OrphanEndRecords}
	if got != want || e.DryRun != r.DryRun {
		t.Fatalf("final event [scanned notDue pruned kept orphanEnds] = %v dryRun=%t, report %v dryRun=%t", got, e.DryRun, want, r.DryRun)
	}
}

func TestPrune_ProgressReportsEveryPhaseWithoutChangingTheDryRun(t *testing.T) {
	t.Parallel()
	f, _ := seed(t)
	opts := Options{Policy: allStates(), DryRun: true, SweepGrace: 24 * time.Hour, Now: now}
	before := f.contents()

	plain, plainBudget, err := measurePrune(t.Context(), f.store, opts, 0)
	if err != nil {
		t.Fatal(err)
	}
	var log progressLog
	opts.Progress = log.record
	observed, observedBudget, err := measurePrune(t.Context(), f.store, opts, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(plain, observed) {
		t.Fatalf("report with progress differs:\nwithout %+v\nwith    %+v", plain, observed)
	}
	for _, op := range []string{"Get", "Exists", "List", "ListPrefixes", "ReadRange", "ReaderAt", "Put", "Delete", "CompareAndSwap"} {
		if a, b := plainBudget.total(op), observedBudget.total(op); a != b {
			t.Errorf("%s calls: %d without progress, %d with", op, a, b)
		}
	}
	if observedBudget.mutations() != 0 || !reflect.DeepEqual(before, f.contents()) {
		t.Fatal("a dry run with progress changed storage")
	}

	checkProgress(t, &log)
	want := []Phase{PhaseDiscovery, PhaseRuns, PhaseEndRecords, PhaseSweep}
	if got := log.phases(ProgressPhaseStarted); !slices.Equal(got, want) {
		t.Fatalf("phases started %v, want %v", got, want)
	}
	if got := log.phases(ProgressPhaseFinished); !slices.Equal(got, want) {
		t.Fatalf("phases finished %v, want %v", got, want)
	}
	end := log.last()
	if end.Status != StatusCompleted || end.Err != nil || end.Candidates != 4 || end.Examined != 4 || !end.DryRun {
		t.Fatalf("final event = %+v, want completed dry run over 4 candidates", end)
	}
	assertCountsMatch(t, end, observed)
	if end.Pruned == 0 || end.NotDue == 0 {
		t.Fatalf("fixture should both prune a run and find one not due: %+v", end)
	}
}

func TestPrune_ProgressOfARealPruneCountsRemovals(t *testing.T) {
	t.Parallel()
	f, _ := seed(t)
	var log progressLog
	report := f.prune(Options{Policy: allStates(), Progress: log.record})
	checkProgress(t, &log)
	end := log.last()
	if end.DryRun || end.Status != StatusCompleted {
		t.Fatalf("final event = %+v, want a completed real prune", end)
	}
	assertCountsMatch(t, end, report)
	if discovery := log.events[0]; discovery.Kind != ProgressPhaseStarted || discovery.Candidates != UnknownCandidates {
		t.Fatalf("first event = %+v, want discovery started with unknown candidates", discovery)
	}
}

func TestPrune_ProgressOfAnEmptyDataset(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var log progressLog
	report := f.prune(Options{Policy: allStates(), DryRun: true, Progress: log.record})
	checkProgress(t, &log)
	if end := log.last(); end.Candidates != 0 || end.Examined != 0 || end.Status != StatusCompleted {
		t.Fatalf("final event = %+v, want a completed prune of no candidates", end)
	}
	assertCountsMatch(t, log.last(), report)
}

// failingGet fails every Get under prefix.
type failingGet struct {
	lode.RangeStore
	prefix string
	err    error
}

func (s failingGet) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	if strings.HasPrefix(path, s.prefix) {
		return nil, s.err
	}
	return s.RangeStore.Get(ctx, path)
}

func TestPrune_ProgressOfAFailedPruneReportsNoCompletion(t *testing.T) {
	t.Parallel()
	f, cfgs := seed(t)
	broken := errors.New("injected read failure")
	store := failingGet{RangeStore: f.store, prefix: qlode.RunRecordDir(cfgs["succeeded"]), err: broken}
	var log progressLog
	report, err := Prune(t.Context(), "quarry", func() (lode.RangeStore, error) { return store, nil },
		Options{Policy: allStates(), DryRun: true, Now: now, Progress: log.record})
	if !errors.Is(err, broken) {
		t.Fatalf("Prune = %v, want the injected failure", err)
	}
	checkProgress(t, &log)
	end := log.last()
	if end.Status != StatusFailed || !errors.Is(end.Err, broken) || end.Phase != PhaseRuns {
		t.Fatalf("final event = %+v, want failed in the runs phase", end)
	}
	if slices.Contains(log.phases(ProgressPhaseFinished), PhaseRuns) {
		t.Fatal("a failed runs phase reported completion")
	}
	assertCountsMatch(t, end, report)
}

func TestPrune_ProgressOfACanceledPruneKeepsThePartialCounts(t *testing.T) {
	t.Parallel()
	f, _ := seed(t)
	before := f.contents()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var log progressLog
	observe := func(p Progress) {
		log.record(p)
		if p.Kind == ProgressRuns && p.Examined == 1 {
			cancel()
		}
	}
	report, err := Prune(ctx, "quarry", f.factory, Options{Policy: allStates(), DryRun: true, Now: now, Progress: observe})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Prune after cancel = %v, want context.Canceled", err)
	}
	checkProgress(t, &log)
	end := log.last()
	if end.Status != StatusCanceled || end.Examined >= 4 {
		t.Fatalf("final event = %+v, want canceled before every run was examined", end)
	}
	if slices.Contains(log.phases(ProgressPhaseFinished), PhaseRuns) {
		t.Fatal("a canceled runs phase reported completion")
	}
	assertCountsMatch(t, end, report)
	if !reflect.DeepEqual(before, f.contents()) {
		t.Fatal("a canceled dry run changed storage")
	}
}

func TestPrune_InvalidOptionsReportNoProgress(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var log progressLog
	_, err := Prune(t.Context(), "quarry", f.factory, Options{Now: now, Progress: log.record})
	if !errors.Is(err, ErrInvalidOptions) || len(log.events) != 0 {
		t.Fatalf("Prune with no state = %v and %d events, want ErrInvalidOptions and none", err, len(log.events))
	}
}

func TestProgress_CoalescesTheRunCounts(t *testing.T) {
	t.Parallel()
	var log progressLog
	p := newProgress(log.record, true)
	p.listed(1000)
	var r Report
	for range 1000 {
		r.RunsScanned++
		r.NotDue++
		p.examined(&r)
	}
	// One event per stride of 10, unless the loop took over a second between two.
	if n := len(log.events); n < 100 || n > 110 {
		t.Fatalf("1000 runs reported %d events, want about 100", n)
	}
	if end := log.last(); end.Examined != 1000 || end.Candidates != 1000 {
		t.Fatalf("last event = %+v, want all 1000 examined", end)
	}
	var none *progress
	none.beginPhase(PhaseRuns, &r)
	none.listed(1)
	none.miss()
	none.examined(&r)
	none.endPhase(&r)
	none.finish(&r, nil)
	if newProgress(nil, false) != nil {
		t.Fatal("newProgress(nil) returned a reporter")
	}
}

// runCounts is the run counts of one event: examined, not due, pruned, kept.
type runCounts [4]int

func countsOf(e Progress) runCounts { return runCounts{e.Examined, e.NotDue, e.Pruned, e.Kept} }

// Each run-count update states the counts after that run, in key order, and
// the end-records and sweep phases carry the run counts unchanged.
func TestPrune_ProgressUpdatesFollowEachRun(t *testing.T) {
	t.Parallel()
	f, cfgs := seed(t)
	// Without its start record, the failed run leaves one orphaned end record.
	if err := f.store.Delete(t.Context(), qlode.RunRecordDir(cfgs["failed"])+qlode.StartRecordName); err != nil {
		t.Fatal(err)
	}
	var log progressLog
	report := f.prune(Options{Policy: allStates(), DryRun: true, SweepGrace: 24 * time.Hour, Progress: log.record})
	checkProgress(t, &log)
	var updates []runCounts
	for _, e := range log.events {
		if e.Kind == ProgressRuns {
			updates = append(updates, countsOf(e))
		}
	}
	// Key order: unterminated r2 (still writing, so not due), succeeded r3
	// (due), recent r4 (not due).
	want := []runCounts{{1, 1, 0, 0}, {2, 1, 1, 0}, {3, 2, 1, 0}}
	if !slices.Equal(updates, want) {
		t.Fatalf("run-count updates %v, want %v", updates, want)
	}
	for _, e := range log.events {
		late := e.Phase == PhaseEndRecords && e.Kind == ProgressPhaseFinished || e.Phase == PhaseSweep
		if late && (countsOf(e) != want[len(want)-1] || e.OrphanEndRecords != 1) {
			t.Fatalf("%s %s event = %+v, want the final run counts and 1 orphaned end record", e.Phase, e.Kind, e)
		}
	}
	assertCountsMatch(t, log.last(), report)
}

// A run named by RunID that was never stored counts as missing, as does a
// listed run whose start record is gone when read.
func TestPrune_ProgressCountsMissingRuns(t *testing.T) {
	t.Parallel()
	t.Run("requested run never stored", func(t *testing.T) {
		f, _ := seed(t)
		var log progressLog
		f.prune(Options{Policy: allStates(), DryRun: true, Selector: reader.Selector{Source: "src", Category: "cat", Day: oldDay}, RunID: "nope", Progress: log.record})
		if end := log.last(); end.Candidates != 1 || end.Missing != 1 || end.Scanned != 0 {
			t.Fatalf("final event = %+v, want 1 candidate, missing", end)
		}
	})
	t.Run("listed run gone when read", func(t *testing.T) {
		f, cfgs := seed(t)
		store := failingOp{RangeStore: f.store, op: "Get", prefix: qlode.RunRecordDir(cfgs["succeeded"]) + qlode.StartRecordName, err: lode.ErrNotFound}
		var log progressLog
		_, err := Prune(t.Context(), "quarry", func() (lode.RangeStore, error) { return store, nil },
			Options{Policy: allStates(), DryRun: true, Now: now, Progress: log.record})
		if err != nil {
			t.Fatal(err)
		}
		if end := log.last(); end.Candidates != 4 || end.Missing != 1 || end.Scanned != 3 {
			t.Fatalf("final event = %+v, want 4 candidates, 1 missing, 3 scanned", end)
		}
	})
}

// failingOp fails one operation on keys under prefix, or on exactly prefix
// when exact is set.
type failingOp struct {
	lode.RangeStore
	op, prefix string
	exact      bool
	err        error
}

func (s failingOp) hit(op, key string) bool {
	if op != s.op {
		return false
	}
	if s.exact {
		return key == s.prefix
	}
	return strings.HasPrefix(key, s.prefix)
}

func (s failingOp) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	if s.hit("Get", path) {
		return nil, s.err
	}
	return s.RangeStore.Get(ctx, path)
}

func (s failingOp) List(ctx context.Context, prefix string) ([]string, error) {
	if s.hit("List", prefix) {
		return nil, s.err
	}
	return s.RangeStore.List(ctx, prefix)
}

func (s failingOp) Delete(ctx context.Context, path string) error {
	if s.hit("Delete", path) {
		return s.err
	}
	return s.RangeStore.Delete(ctx, path)
}

// Each error exit ends in its own phase, failed, with the partial counts and
// no completion of that phase.
func TestPrune_ProgressOfEachErrorExit(t *testing.T) {
	t.Parallel()
	broken := errors.New("injected store failure")
	cases := []struct {
		name   string
		store  func(f *fixture, cfgs map[string]qlode.Config) failingOp
		opts   Options
		phase  Phase
		counts runCounts
	}{
		{
			name: "discovery listing",
			store: func(f *fixture, _ map[string]qlode.Config) failingOp {
				return failingOp{RangeStore: f.store, op: "List", prefix: qlode.RunRecordPrefix("quarry")}
			},
			opts:  Options{Policy: allStates(), DryRun: true},
			phase: PhaseDiscovery,
		},
		{
			name: "removal of a due run",
			store: func(f *fixture, cfgs map[string]qlode.Config) failingOp {
				return failingOp{RangeStore: f.store, op: "Delete", prefix: qlode.RunRecordDir(cfgs["succeeded"])}
			},
			opts:   Options{Policy: allStates()},
			phase:  PhaseRuns,
			counts: runCounts{3, 1, 1, 1},
		},
		{
			name: "orphaned end record deletion",
			store: func(f *fixture, cfgs map[string]qlode.Config) failingOp {
				if err := f.store.Delete(f.t.Context(), qlode.RunRecordDir(cfgs["failed"])+qlode.StartRecordName); err != nil {
					f.t.Fatal(err)
				}
				return failingOp{RangeStore: f.store, op: "Delete", prefix: qlode.RunRecordDir(cfgs["failed"]) + qlode.EndRecordName}
			},
			opts:   Options{Policy: Policy{Succeeded: dueAge}},
			phase:  PhaseEndRecords,
			counts: runCounts{3, 2, 1, 0},
		},
		{
			name: "dataset sweep",
			store: func(f *fixture, _ map[string]qlode.Config) failingOp {
				return failingOp{RangeStore: f.store, op: "List", prefix: "datasets/quarry/", exact: true}
			},
			opts:   Options{Policy: Policy{Failed: dueAge}, DryRun: true, SweepGrace: 24 * time.Hour},
			phase:  PhaseSweep,
			counts: runCounts{4, 3, 1, 0},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, cfgs := seed(t)
			store := tc.store(f, cfgs)
			store.err = broken
			var log progressLog
			opts := tc.opts
			opts.Now, opts.Progress = now, log.record
			report, err := Prune(t.Context(), "quarry", func() (lode.RangeStore, error) { return store, nil }, opts)
			if !errors.Is(err, broken) {
				t.Fatalf("Prune = %v, want the injected failure", err)
			}
			checkProgress(t, &log)
			end := log.last()
			if end.Status != StatusFailed || !errors.Is(end.Err, broken) || end.Phase != tc.phase || countsOf(end) != tc.counts {
				t.Fatalf("final event = %+v, want failed in %s with counts %v", end, tc.phase, tc.counts)
			}
			if tc.phase == PhaseDiscovery && end.Candidates != UnknownCandidates {
				t.Fatalf("a failed discovery reported %d candidates, want unknown", end.Candidates)
			}
			if slices.Contains(log.phases(ProgressPhaseFinished), tc.phase) {
				t.Fatalf("the failed %s phase reported completion", tc.phase)
			}
			assertCountsMatch(t, end, report)
		})
	}
}

// A count below the stride is held until a second has passed since the last
// update, then reported.
func TestProgress_ReportsAfterTheIntervalBelowTheStride(t *testing.T) {
	t.Parallel()
	clock := time.Unix(0, 0)
	var log progressLog
	p := newProgress(log.record, false)
	p.now = func() time.Time { return clock }
	p.start, p.reportedAt = clock, clock
	p.listed(1000) // stride 10
	r := Report{RunsScanned: 1, NotDue: 1}
	p.examined(&r)
	if len(log.events) != 0 {
		t.Fatalf("an update below the stride was reported before the interval: %+v", log.events)
	}
	clock = clock.Add(progressInterval)
	r.RunsScanned, r.NotDue = 2, 2
	p.examined(&r)
	if len(log.events) != 1 || log.last().Examined != 2 || log.last().Elapsed != progressInterval {
		t.Fatalf("after the interval: %+v, want one update of 2 examined at 1s", log.events)
	}
}

// With the clock held still, the stride rounds up without overflowing: 199
// candidates take a stride of 2 (100 updates, the last at 199, where a stride
// rounded down would report 199), and math.MaxInt candidates keep a large
// stride, so one run below it reports nothing.
func TestProgress_StrideRoundsUpWithoutOverflow(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name               string
		candidates, runs   int
		updates, lastCount int
	}{
		{"uneven count", 199, 199, 100, 199},
		{"count too large to reach", math.MaxInt, 1, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := time.Unix(0, 0)
			var log progressLog
			p := newProgress(log.record, true)
			p.now = func() time.Time { return clock }
			p.start, p.reportedAt = clock, clock
			p.listed(tc.candidates)
			var r Report
			for range tc.runs {
				r.RunsScanned++
				r.NotDue++
				p.examined(&r)
			}
			if n := len(log.events); n != tc.updates {
				t.Fatalf("%d runs reported %d updates, want %d", tc.runs, n, tc.updates)
			}
			if tc.updates > 0 && log.last().Examined != tc.lastCount {
				t.Fatalf("the last update is at %d, want %d", log.last().Examined, tc.lastCount)
			}
		})
	}
}


// A panic inside the prune propagates, and no ProgressFinished announces an
// outcome the prune never returned.
func TestPrune_PanicReportsNoFinish(t *testing.T) {
	t.Parallel()
	var log progressLog
	factory := func() (lode.RangeStore, error) { panic("factory exploded") }
	recovered := func() (r any) {
		defer func() { r = recover() }()
		_, _ = Prune(t.Context(), "quarry", factory, Options{Policy: allStates(), DryRun: true, Now: now, Progress: log.record})
		return nil
	}()
	if recovered != "factory exploded" {
		t.Fatalf("recovered %v, want the factory's panic", recovered)
	}
	if got := log.phases(ProgressFinished); len(got) != 0 {
		t.Fatalf("a panicking prune reported a finish: %+v", log.events)
	}
	if len(log.events) != 1 || log.events[0].Kind != ProgressPhaseStarted || log.events[0].Phase != PhaseDiscovery {
		t.Fatalf("events = %+v, want only the discovery start", log.events)
	}
}
