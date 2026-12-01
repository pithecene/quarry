package retention

import (
	"context"
	"errors"
	"time"
)

// Phase names a stage of a prune.
type Phase string

// Phases of a prune, in the order it runs them.
const (
	// PhaseDiscovery opens the dataset and lists the run keys under the
	// selectors. The listing returns whole, so the phase reports only before
	// and after it.
	PhaseDiscovery Phase = "discovery"
	// PhaseRuns examines each listed run and removes each due run, or in a
	// dry run previews its removal.
	PhaseRuns Phase = "runs"
	// PhaseEndRecords deletes the end records that have no start record, or
	// in a dry run counts them.
	PhaseEndRecords Phase = "end-records"
	// PhaseSweep sweeps the dataset and the artifact namespace. It runs only
	// when Options.SweepGrace is positive.
	PhaseSweep Phase = "sweep"
)

// ProgressKind classifies a Progress event.
type ProgressKind string

// Progress kinds.
const (
	// ProgressPhaseStarted reports that a phase began.
	ProgressPhaseStarted ProgressKind = "phase-started"
	// ProgressRuns reports the run counts during PhaseRuns.
	ProgressRuns ProgressKind = "runs"
	// ProgressPhaseFinished reports that a phase completed. A phase that
	// fails or is canceled reports none.
	ProgressPhaseFinished ProgressKind = "phase-finished"
	// ProgressFinished is the last event of a prune and carries its Status.
	ProgressFinished ProgressKind = "finished"
)

// Status is the outcome that a ProgressFinished event reports.
type Status string

// Statuses of a finished prune.
const (
	// StatusCompleted reports that Prune returned no error.
	StatusCompleted Status = "completed"
	// StatusFailed reports that Prune returned an error other than a context
	// cancellation or deadline. The report is partial.
	StatusFailed Status = "failed"
	// StatusCanceled reports that Prune returned context.Canceled or
	// context.DeadlineExceeded. The report is partial.
	StatusCanceled Status = "canceled"
)

// UnknownCandidates is the Candidates of an event before the run keys are
// listed.
const UnknownCandidates = -1

// Progress reports how far a prune has come. Its counts are the counts of the
// Report that Prune returns, at the moment of the event.
type Progress struct {
	Kind  ProgressKind
	Phase Phase
	// DryRun is Options.DryRun: Pruned then counts runs that would be
	// removed, and the prune has deleted nothing.
	DryRun bool
	// Candidates is the number of runs to examine: the run keys listed, or the
	// one run that Options.RunID names. It is UnknownCandidates before the
	// discovery returns.
	Candidates int
	// Examined counts the candidates handled so far: Scanned plus Missing.
	Examined int
	// Missing counts candidates whose start record was absent when read: a
	// listed run removed since the listing, or the run that Options.RunID
	// names when it was never stored. They are not in the Report.
	Missing int
	// Scanned, NotDue, Pruned, and Kept are the Report's RunsScanned, NotDue,
	// RunsPruned, and RunsKept. A run whose removal failed is counted as kept,
	// as in the Report.
	Scanned int
	NotDue  int
	Pruned  int
	Kept    int
	// OrphanEndRecords is the Report's OrphanEndRecords once PhaseEndRecords
	// finished, and zero before.
	OrphanEndRecords int
	// Elapsed is the time since the prune began reading storage.
	Elapsed time.Duration
	// Status and Err are set on ProgressFinished. Err is the error that Prune
	// returns.
	Status Status
	Err    error
}

const (
	// progressRunSteps bounds the ProgressRuns events of a prune by count: one
	// each time Examined advances by about 1/progressRunSteps of Candidates.
	progressRunSteps = 100
	// progressInterval bounds them by time: one when this long has passed
	// since the last event, at most one per run.
	progressInterval = time.Second
)

// progress delivers a prune's events to Options.Progress. Prune runs on one
// goroutine and calls it from that goroutine only, so deliveries are
// serialized and none outlives the prune. A nil *progress reports nothing.
type progress struct {
	fn         func(Progress)
	dryRun     bool
	start      time.Time
	phase      Phase
	candidates int
	missing    int
	now        func() time.Time
	stride     int
	reported   int
	reportedAt time.Time
}

func newProgress(fn func(Progress), dryRun bool) *progress {
	if fn == nil {
		return nil
	}
	now := time.Now()
	return &progress{fn: fn, dryRun: dryRun, start: now, candidates: UnknownCandidates, stride: 1, reportedAt: now, now: time.Now}
}

func (p *progress) beginPhase(phase Phase, r *Report) {
	if p == nil {
		return
	}
	p.phase = phase
	p.emit(ProgressPhaseStarted, r, nil)
}

func (p *progress) endPhase(r *Report) {
	if p == nil {
		return
	}
	p.emit(ProgressPhaseFinished, r, nil)
}

// listed records the number of run keys the discovery listed.
func (p *progress) listed(n int) {
	if p == nil {
		return
	}
	p.candidates = n
	// The stride rounds up, so the runs phase reports at most progressRunSteps
	// counts by count.
	p.stride = 1
	if n > 0 {
		p.stride = 1 + (n-1)/progressRunSteps // ceiling without overflow
	}
}

// miss counts a candidate whose start record was absent when read.
func (p *progress) miss() {
	if p != nil {
		p.missing++
	}
}

// examined reports the run counts when Examined has advanced by a stride, has
// reached Candidates, or has not been reported for progressInterval.
func (p *progress) examined(r *Report) {
	if p == nil {
		return
	}
	n := r.RunsScanned + p.missing
	if n == p.candidates || n-p.reported >= p.stride || p.now().Sub(p.reportedAt) >= progressInterval {
		p.emit(ProgressRuns, r, nil)
	}
}

func (p *progress) finish(r *Report, err error) {
	if p == nil {
		return
	}
	p.emit(ProgressFinished, r, err)
}

func (p *progress) emit(kind ProgressKind, r *Report, err error) {
	e := Progress{
		Kind: kind, Phase: p.phase, DryRun: p.dryRun, Candidates: p.candidates,
		Examined: r.RunsScanned + p.missing, Missing: p.missing,
		Scanned: r.RunsScanned, NotDue: r.NotDue, Pruned: r.RunsPruned, Kept: r.RunsKept,
		OrphanEndRecords: r.OrphanEndRecords, Elapsed: p.now().Sub(p.start),
	}
	if kind == ProgressFinished {
		e.Status, e.Err = finishedStatus(err), err
	}
	p.reported, p.reportedAt = e.Examined, p.now()
	p.fn(e)
}

func finishedStatus(err error) Status {
	switch {
	case err == nil:
		return StatusCompleted
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return StatusCanceled
	default:
		return StatusFailed
	}
}
