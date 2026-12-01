package retention

import (
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pithecene/lode/lode"

	qlode "github.com/pithecene/quarry/lode"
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
		case e.Examined != e.Scanned+e.Vanished, e.Scanned != e.NotDue+e.Pruned+e.Kept:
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
	none.vanish()
	none.examined(&r)
	none.endPhase(&r)
	none.finish(&r, nil)
	if newProgress(nil, false) != nil {
		t.Fatal("newProgress(nil) returned a reporter")
	}
}
