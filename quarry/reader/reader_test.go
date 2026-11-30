package reader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pithecene/lode/lode"

	"github.com/pithecene/quarry/internal/legacydata"
	"github.com/pithecene/quarry/iox"
	"github.com/pithecene/quarry/ipc"
	qlode "github.com/pithecene/quarry/lode"
	"github.com/pithecene/quarry/metrics"
	"github.com/pithecene/quarry/types"
)

// fixture writes runs through the real write path into one memory store.
type fixture struct {
	t       *testing.T
	store   lode.RangeStore
	factory lode.Factory[lode.RangeStore]
}

func newFixture(t *testing.T) *fixture {
	store := lode.NewMemory()
	return &fixture{t: t, store: store, factory: func() (lode.RangeStore, error) { return store, nil }}
}

type runSpec struct {
	source, category, day, runID string
	events                       []types.EventType // written in order, seq from 1
	end                          *qlode.RunEnd     // nil: no end record
}

// write writes the run with a one-byte artifact chunk.
func (f *fixture) write(spec runSpec) {
	f.t.Helper()
	f.writeWithChunk(spec, []byte("x"))
}

// chunkRecord is an artifact chunk record as a release before 0.15 wrote
// it: the runtime writes none, and readers still read them.
type chunkRecord struct {
	artifactID string
	seq        int64
	isLast     bool
	data       []byte
}

// writeWithChunk writes the run with the given bytes as its one artifact
// chunk, and no commit record for it.
func (f *fixture) writeWithChunk(spec runSpec, chunk []byte) {
	f.t.Helper()
	f.writeRun(spec, []chunkRecord{{artifactID: "a1", seq: 1, isLast: true, data: chunk}}, nil)
}

// writeChunkRecords writes chunk records into the run's artifact partition,
// at cumulative offsets per artifact, as earlier releases wrote them.
func (f *fixture) writeChunkRecords(cfg qlode.Config, chunks []chunkRecord) {
	f.t.Helper()
	if len(chunks) == 0 {
		return
	}
	ctx := f.t.Context()
	offsets := map[string]int64{}
	records := make([]lode.D, 0, len(chunks))
	for _, c := range chunks {
		records = append(records, lode.D{
			"record_kind": qlode.RecordKindArtifactChunk, "artifact_id": c.artifactID, "seq": c.seq, "is_last": c.isLast,
			"offset": offsets[c.artifactID], "length": int64(len(c.data)), "data": c.data, "event_type": string(types.EventTypeArtifact),
			"source": cfg.Source, "category": cfg.Category, "day": cfg.Day, "run_id": cfg.RunID,
		})
		offsets[c.artifactID] += int64(len(c.data))
	}
	ds, err := qlode.OpenDataset(ctx, cfg.Dataset, f.store)
	if err != nil {
		f.t.Fatalf("OpenDataset: %v", err)
	}
	if _, err := ds.Write(ctx, records, nil); err != nil {
		f.t.Fatalf("chunks: %v", err)
	}
}

// writeLegacyCommit writes the artifact commit record of an earlier release,
// without storage fields, for the chunk records that precede it.
func (f *fixture) writeLegacyCommit(cfg qlode.Config, commit *types.EventEnvelope) {
	f.t.Helper()
	ctx := f.t.Context()
	rec := lode.D{
		"record_kind": qlode.RecordKindArtifactEvent, "contract_version": commit.ContractVersion, "event_id": commit.EventID,
		"run_id": commit.RunID, "seq": commit.Seq, "event_type": string(commit.Type), "ts": commit.Ts, "attempt": commit.Attempt,
		"source": cfg.Source, "category": cfg.Category, "day": cfg.Day,
	}
	for _, k := range []string{"artifact_id", "name", "content_type", "size_bytes"} {
		rec[k] = commit.Payload[k]
	}
	ds, err := qlode.OpenDataset(ctx, cfg.Dataset, f.store)
	if err != nil {
		f.t.Fatalf("OpenDataset: %v", err)
	}
	if _, err := ds.Write(ctx, []lode.D{rec}, nil); err != nil {
		f.t.Fatalf("commit: %v", err)
	}
}

// writeRun writes the run through the real write path: its start record,
// its events, the artifact chunk records of an earlier release, its
// metrics, and its end record. A commit event for the chunks, when commit
// is not nil, is written as a record directly, since the client refuses a
// commit without a storage result.
func (f *fixture) writeRun(spec runSpec, chunks []chunkRecord, commit *types.EventEnvelope) {
	f.t.Helper()
	cfg := qlode.Config{Dataset: "quarry", Source: spec.source, Category: spec.category, Day: spec.day, RunID: spec.runID}
	c, err := qlode.NewLodeClientWithFactory(f.t.Context(), cfg, f.factory)
	if err != nil {
		f.t.Fatalf("client: %v", err)
	}
	ctx := f.t.Context()
	day, err := time.Parse(time.DateOnly, spec.day)
	if err != nil {
		f.t.Fatalf("day: %v", err)
	}
	if err := c.WriteStartRecord(ctx, &types.RunMeta{RunID: spec.runID, Attempt: 1}, day.Add(time.Hour), nil); err != nil {
		f.t.Fatalf("start: %v", err)
	}
	// Write events in two batches, out of seq order across event types, so
	// ReadEvents has to order them.
	for i, v := range slices.Backward(spec.events) {
		ev := &types.EventEnvelope{
			ContractVersion: types.ContractVersion, EventID: fmt.Sprintf("e%d", i+1), RunID: spec.runID,
			Seq: int64(i + 1), Type: v, Ts: "2026-10-21T01:00:00Z", Payload: map[string]any{"n": i + 1}, Attempt: 1,
		}
		if err := c.WriteEvents(ctx, "quarry", spec.runID, []*types.EventEnvelope{ev}); err != nil {
			f.t.Fatalf("events: %v", err)
		}
	}
	f.writeChunkRecords(cfg, chunks)
	if commit != nil {
		f.writeLegacyCommit(cfg, commit)
	}
	if err := legacydata.WriteMetrics(ctx, f.factory, cfg, metricsSnapshot(spec.runID), time.Now()); err != nil {
		f.t.Fatalf("metrics: %v", err)
	}
	if spec.end != nil {
		if err := c.WriteEndRecord(ctx, *spec.end); err != nil {
			f.t.Fatalf("end: %v", err)
		}
	}
}

func (f *fixture) reader() *Reader {
	f.t.Helper()
	r, err := New("quarry", f.factory)
	if err != nil {
		f.t.Fatalf("New: %v", err)
	}
	return r
}

func ended(outcome types.OutcomeStatus, terminal types.EventType) *qlode.RunEnd {
	return &qlode.RunEnd{EndedAt: time.Date(2026, 10, 21, 2, 0, 0, 0, time.UTC), Outcome: outcome, Terminal: terminal, EventCount: 2}
}

func seedRuns(t *testing.T) *fixture {
	f := newFixture(t)
	f.write(runSpec{"src", "cat", "2026-10-21", "r1", []types.EventType{types.EventTypeItem, types.EventTypeRunComplete}, ended(types.OutcomeSuccess, types.EventTypeRunComplete)})
	f.write(runSpec{"src", "cat", "2026-10-21", "r2", []types.EventType{types.EventTypeItem, types.EventTypeRunError}, ended(types.OutcomeScriptError, types.EventTypeRunError)})
	f.write(runSpec{"src", "cat", "2026-10-22", "r3", []types.EventType{types.EventTypeItem}, nil})
	f.write(runSpec{"src", "other", "2026-10-21", "r4", []types.EventType{types.EventTypeItem}, ended(types.OutcomeSuccess, types.EventTypeRunComplete)})
	f.write(runSpec{"a/b", "cat", "2026-10-21", "r5", []types.EventType{types.EventTypeItem}, nil})
	return f
}

func runIDs(p Page) []string {
	out := make([]string, 0, len(p.Runs))
	for _, r := range p.Runs {
		out = append(out, r.RunID)
	}
	return out
}

func TestListRuns_SelectorsStatesAndOrder(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	ctx := t.Context()
	cases := []struct {
		name string
		sel  Selector
		opts ListOptions
		want string
	}{
		{"whole dataset", Selector{}, ListOptions{}, "[r5 r1 r2 r3 r4]"},
		{"source", Selector{Source: "src"}, ListOptions{}, "[r1 r2 r3 r4]"},
		{"source and category", Selector{Source: "src", Category: "cat"}, ListOptions{}, "[r1 r2 r3]"},
		{"source, category, day", Selector{Source: "src", Category: "cat", Day: "2026-10-21"}, ListOptions{}, "[r1 r2]"},
		{"encoded source", Selector{Source: "a/b"}, ListOptions{}, "[r5]"},
		{"succeeded", Selector{Source: "src"}, ListOptions{State: StateSucceeded}, "[r1 r4]"},
		{"failed", Selector{Source: "src"}, ListOptions{State: StateFailed}, "[r2]"},
		{"unterminated", Selector{Source: "src"}, ListOptions{State: StateUnterminated}, "[r3]"},
		{"unknown source", Selector{Source: "nope"}, ListOptions{}, "[]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := r.ListRuns(ctx, tc.sel, tc.opts)
			if err != nil {
				t.Fatalf("ListRuns: %v", err)
			}
			if got := fmt.Sprint(runIDs(p)); got != tc.want {
				t.Fatalf("runs = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestListRuns_RunFields(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	p, err := r.ListRuns(t.Context(), Selector{Source: "src", Category: "cat"}, ListOptions{})
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	r1, r3 := p.Runs[0], p.Runs[2]
	if r1.State != StateSucceeded || *r1.Outcome != "success" || *r1.Terminal != "run_complete" || *r1.EventCount != 2 {
		t.Errorf("r1 = %+v", r1)
	}
	if r1.Partition != "source=src/category=cat/day=2026-10-21/run_id=r1/" || r1.StartedAt == nil || *r1.StartedAt != "2026-10-21T01:00:00Z" || r1.Backfilled {
		t.Errorf("r1 start fields = %q %v backfilled=%v", r1.Partition, r1.StartedAt, r1.Backfilled)
	}
	if r3.State != StateUnterminated || r3.EndedAt != nil || r3.Outcome != nil || r3.EventCount != nil {
		t.Errorf("unterminated r3 should have null end fields: %+v", r3)
	}
}

func TestListRuns_Paging(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	ctx := t.Context()
	var got []string
	var after string
	pages := 0
	for {
		p, err := r.ListRuns(ctx, Selector{Source: "src"}, ListOptions{Limit: 2, After: after})
		if err != nil {
			t.Fatalf("ListRuns: %v", err)
		}
		pages++
		got = append(got, runIDs(p)...)
		if p.Next == "" {
			break
		}
		after = p.Next
	}
	if fmt.Sprint(got) != "[r1 r2 r3 r4]" || pages != 2 {
		t.Fatalf("paged = %v in %d pages, want [r1 r2 r3 r4] in 2", got, pages)
	}
}

func TestListRuns_Errors(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	ctx := t.Context()
	if _, err := r.ListRuns(ctx, Selector{Category: "cat"}, ListOptions{}); !errors.Is(err, ErrSelectorOrder) {
		t.Errorf("category without source: %v", err)
	}
	if _, err := r.ListRuns(ctx, Selector{Source: "src", Day: "2026-10-21"}, ListOptions{}); !errors.Is(err, ErrSelectorOrder) {
		t.Errorf("day without category: %v", err)
	}
	if _, err := r.ListRuns(ctx, Selector{Source: "src"}, ListOptions{After: "datasets/elsewhere/x"}); !errors.Is(err, ErrInvalidCursor) {
		t.Errorf("foreign cursor: %v", err)
	}
	if _, err := r.ListRuns(ctx, Selector{}, ListOptions{State: "running"}); !errors.Is(err, ErrInvalidState) {
		t.Errorf("running state: %v", err)
	}
	if _, err := New("../x", seedRuns(t).factory); !errors.Is(err, qlode.ErrInvalidRunKey) {
		t.Errorf("unsafe dataset: %v", err)
	}
}

// Stores normalize "." and ".." segments, which would widen a prefix
// beyond the selected runs.
func TestListRuns_RejectsDotSelectors(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	for _, sel := range []Selector{{Source: ".."}, {Source: "src", Category: "cat", Day: ".."}, {Source: "src/../x"}} {
		if _, err := r.ListRuns(t.Context(), sel, ListOptions{}); !errors.Is(err, qlode.ErrInvalidRunKey) {
			t.Errorf("selector %+v: err = %v, want ErrInvalidRunKey", sel, err)
		}
	}
	if _, err := r.FindRun(t.Context(), Selector{Source: "src", Category: "cat", Day: "2026-10-21"}, ".."); !errors.Is(err, qlode.ErrInvalidRunKey) {
		t.Errorf("FindRun dot run id: %v", err)
	}
}

// A cursor must be a start-record key: an arbitrary path under the prefix
// would silently skip runs.
func TestListRuns_RejectsNonStartKeyCursor(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	for _, after := range []string{
		"datasets/quarry/runs/src/z",
		"datasets/quarry/runs/src/cat/2026-10-21/r1/end.json",
		"datasets/quarry/runs/src/cat/2026-10-21/start.json",
		"datasets/quarry/runs/src/cat/2026-10-21/r\\1/start.json",   // raw backslash: never written
		"datasets/quarry/runs/src/cat/2026-10-21/r%31/start.json",   // non-canonical encoding of "r1"
		"datasets/quarry/runs/src/cat/2026-10-21/%2E%2E/start.json", // ".." run ID
	} {
		if _, err := r.ListRuns(t.Context(), Selector{Source: "src"}, ListOptions{After: after}); !errors.Is(err, ErrInvalidCursor) {
			t.Errorf("cursor %q: err = %v, want ErrInvalidCursor", after, err)
		}
	}
}

// With a state filter, a page that fills on the last match carries no
// cursor: there is no further matching run.
func TestListRuns_NoCursorWhenNoFurtherMatch(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	p, err := r.ListRuns(t.Context(), Selector{Source: "src"}, ListOptions{State: StateFailed, Limit: 1})
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	if fmt.Sprint(runIDs(p)) != "[r2]" || p.Next != "" {
		t.Fatalf("page = %v next %q, want [r2] and no cursor", runIDs(p), p.Next)
	}
	p, err = r.ListRuns(t.Context(), Selector{Source: "src"}, ListOptions{State: StateSucceeded, Limit: 1})
	if err != nil || fmt.Sprint(runIDs(p)) != "[r1]" || p.Next == "" {
		t.Fatalf("page = %v next %q err %v, want [r1] with a cursor (r4 matches)", runIDs(p), p.Next, err)
	}
}

// An end record without a start record (left by a start write that failed
// and was never persisted) is ignored: runs are listed by their start record only.
func TestListRuns_IgnoresEndWithoutStart(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	cfg := qlode.Config{Dataset: "quarry", Source: "src", Category: "cat", Day: "2026-10-21", RunID: "orphan"}
	c, _ := qlode.NewLodeClientWithFactory(t.Context(), cfg, f.factory)
	if err := c.WriteEndRecord(t.Context(), *ended(types.OutcomeExecutorCrash, "")); err != nil {
		t.Fatalf("end: %v", err)
	}
	p, err := f.reader().ListRuns(t.Context(), Selector{}, ListOptions{})
	if err != nil || len(p.Runs) != 0 {
		t.Fatalf("runs = %v err = %v, want none", runIDs(p), err)
	}
}

func TestReadEvents_OrderedEventsOnly(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	ctx := t.Context()
	p, _ := r.ListRuns(ctx, Selector{Source: "src", Category: "cat", Day: "2026-10-21"}, ListOptions{})
	evs, err := r.ReadEvents(ctx, p.Runs[0]) // r1: item, run_complete
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	if len(evs) != 2 {
		t.Fatalf("got %d events, want 2 (no chunks, no metrics): %v", len(evs), evs)
	}
	if evs[0]["type"] != "item" || evs[1]["type"] != "run_complete" {
		t.Fatalf("order = %v, %v; want item, run_complete", evs[0]["type"], evs[1]["type"])
	}
	for _, e := range evs {
		if e["run_id"] != "r1" {
			t.Fatalf("event from another run: %v", e)
		}
	}
}

// A run whose artifact chunk is at the IPC maximum reads back. The chunk
// record carries the chunk as base64 on one JSON line, so a reader with a
// line ceiling below that record refuses a run the runtime committed.
func TestReadEvents_ReadsBackAChunkAtMaxChunkSize(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	chunk := bytes.Repeat([]byte("x"), ipc.MaxChunkSize)
	f.writeWithChunk(runSpec{"src", "cat", "2026-10-21", "r1", []types.EventType{types.EventTypeItem, types.EventTypeRunComplete}, ended(types.OutcomeSuccess, types.EventTypeRunComplete)}, chunk)
	r := f.reader()
	ctx := t.Context()
	p, err := r.ListRuns(ctx, Selector{Source: "src", Category: "cat", Day: "2026-10-21"}, ListOptions{})
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	evs, err := r.ReadEvents(ctx, p.Runs[0])
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	if len(evs) != 2 {
		t.Fatalf("got %d events, want 2", len(evs))
	}
}

// r1 and r10 share a raw prefix; the partition prefix ends with "/" so one
// run's events never include another's.
func TestReadEvents_NoPrefixBleed(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.write(runSpec{"src", "cat", "2026-10-21", "r1", []types.EventType{types.EventTypeItem}, nil})
	f.write(runSpec{"src", "cat", "2026-10-21", "r10", []types.EventType{types.EventTypeItem, types.EventTypeItem}, nil})
	r := f.reader()
	p, _ := r.ListRuns(t.Context(), Selector{}, ListOptions{})
	evs, err := r.ReadEvents(t.Context(), p.Runs[0])
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	if p.Runs[0].RunID != "r1" || len(evs) != 1 {
		t.Fatalf("run %s has %d events, want r1 with 1", p.Runs[0].RunID, len(evs))
	}
}

func metricsSnapshot(runID string) metrics.Snapshot {
	return metrics.Snapshot{RunID: runID, Policy: "strict", Executor: "test", StorageBackend: "fs"}
}

func TestNew_RejectsInvalidFactory(t *testing.T) {
	t.Parallel()
	if _, err := New("quarry", nil); err == nil {
		t.Error("nil factory accepted")
	}
	if _, err := New("quarry", func() (lode.RangeStore, error) { return nil, nil }); err == nil {
		t.Error("nil store accepted")
	}
}

// A factory that returns a new store per call must not split listing and
// event reads across stores.
func TestReadEvents_UsesTheListingStore(t *testing.T) {
	t.Parallel()
	f := seedRuns(t)
	calls := 0
	r, err := New("quarry", func() (lode.RangeStore, error) {
		calls++
		if calls == 1 {
			return f.store, nil
		}
		return lode.NewMemory(), nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p, _ := r.ListRuns(t.Context(), Selector{Source: "src", Category: "cat", Day: "2026-10-21"}, ListOptions{})
	evs, err := r.ReadEvents(t.Context(), p.Runs[0])
	if err != nil || len(evs) != 2 {
		t.Fatalf("events = %d err %v, want 2 from the listing store", len(evs), err)
	}
}

// A well-formed cursor naming a run that no longer exists resumes after its
// key position, so paging survives runs deleted between pages.
func TestListRuns_CursorIsAKeyPosition(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	p, err := r.ListRuns(t.Context(), Selector{Source: "src"}, ListOptions{After: "datasets/quarry/runs/src/cat/2026-10-21/r15/start.json"})
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	if got := fmt.Sprint(runIDs(p)); got != "[r2 r3 r4]" {
		t.Fatalf("runs = %s, want [r2 r3 r4]", got)
	}
}

// A backfilled run is listed in the state its terminal event gives it, and
// its events are read from the partition its start record names.
func TestListRuns_BackfilledRun(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	cfg := qlode.Config{Dataset: "quarry", Source: "src", Category: "cat", Day: "2026-10-21", RunID: "legacy"}
	c, err := qlode.NewLodeClientWithFactory(f.t.Context(), cfg, f.factory)
	if err != nil {
		t.Fatal(err)
	}
	for i, et := range []types.EventType{types.EventTypeItem, types.EventTypeRunComplete} {
		ev := &types.EventEnvelope{ContractVersion: types.ContractVersion, EventID: fmt.Sprintf("e%d", i+1), RunID: "legacy", Seq: int64(i + 1), Type: et, Ts: "2026-10-21T01:00:00Z", Attempt: 1}
		if err := c.WriteEvents(t.Context(), "quarry", "legacy", []*types.EventEnvelope{ev}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := qlode.RebuildRunRecords(t.Context(), "quarry", f.factory, qlode.RebuildOptions{}); err != nil {
		t.Fatalf("rebuild: %v", err)
	}

	r := f.reader()
	p, err := r.ListRuns(t.Context(), Selector{Source: "src"}, ListOptions{State: StateSucceeded})
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	if len(p.Runs) != 1 {
		t.Fatalf("runs = %v", runIDs(p))
	}
	run := p.Runs[0]
	if !run.Backfilled || run.StartedAt != nil || run.Outcome != nil || run.EventCount != nil || run.Terminal == nil || *run.Terminal != "run_complete" {
		t.Errorf("backfilled run = %+v", run)
	}
	events, err := r.ReadEvents(t.Context(), run)
	if err != nil || len(events) != 2 {
		t.Fatalf("ReadEvents = %d events, %v", len(events), err)
	}
}

// ReadEvents follows only a run's own partition in the reader's dataset.
func TestReadEvents_RejectsForeignOrAlteredRun(t *testing.T) {
	t.Parallel()
	r := seedRuns(t).reader()
	run, err := r.FindRun(t.Context(), Selector{Source: "src", Category: "cat", Day: "2026-10-21"}, "r1")
	if err != nil {
		t.Fatalf("FindRun: %v", err)
	}
	other := run
	other.Dataset = "elsewhere"
	widened := run
	widened.Partition = "source=src/"
	for name, bad := range map[string]Run{"other dataset": other, "widened partition": widened} {
		if _, err := r.ReadEvents(t.Context(), bad); !errors.Is(err, ErrInvalidRun) {
			t.Errorf("%s: err = %v, want ErrInvalidRun", name, err)
		}
	}
}

// An end record's outcome decides the state; a backfilled record has none,
// so its terminal event does.
func TestEndState(t *testing.T) {
	t.Parallel()
	str := func(s string) *string { return &s }
	for _, tc := range []struct {
		name     string
		outcome  *string
		terminal *string
		want     State
	}{
		{"success", str("success"), str("run_complete"), StateSucceeded},
		{"failure after run_complete", str("policy_failure"), str("run_complete"), StateFailed},
		{"script error", str("script_error"), str("run_error"), StateFailed},
		{"backfilled run_complete", nil, str("run_complete"), StateSucceeded},
		{"backfilled run_error", nil, str("run_error"), StateFailed},
	} {
		if got := endState(endFields{Outcome: tc.outcome, Terminal: tc.terminal}); got != tc.want {
			t.Errorf("%s: state = %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestListRunKeys_DecodesKeysAndSeparatesOthers(t *testing.T) {
	t.Parallel()
	f := seedRuns(t)
	// A start record at a key the write path never produces.
	bad := "datasets/quarry/runs/src/cat/2026-10-21/a b/start.json"
	notDay := "datasets/quarry/runs/src/cat/not-a-day/r1/start.json"
	for _, k := range []string{bad, notDay} {
		if err := f.store.Put(t.Context(), k, strings.NewReader("{}")); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	// An end record whose start record is gone.
	orphan := "datasets/quarry/runs/src/cat/2026-10-21/gone/end.json"
	if err := f.store.Put(t.Context(), orphan, strings.NewReader("{}")); err != nil {
		t.Fatalf("put: %v", err)
	}
	got, err := f.reader().ListRunKeys(t.Context(), Selector{})
	keys, malformed := got.Runs, got.Malformed
	if err != nil {
		t.Fatalf("ListRunKeys: %v", err)
	}
	want := []Key{
		{"a/b", "cat", "2026-10-21", "r5"},
		{"src", "cat", "2026-10-21", "r1"},
		{"src", "cat", "2026-10-21", "r2"},
		{"src", "cat", "2026-10-22", "r3"},
		{"src", "other", "2026-10-21", "r4"},
	}
	if fmt.Sprint(keys) != fmt.Sprint(want) {
		t.Fatalf("keys = %v, want %v", keys, want)
	}
	if fmt.Sprint(malformed) != fmt.Sprint([]string{bad, notDay}) {
		t.Fatalf("malformed = %v", malformed)
	}
	if fmt.Sprint(got.OrphanEnds) != fmt.Sprint([]string{orphan}) {
		t.Fatalf("orphan ends = %v", got.OrphanEnds)
	}
}

// An end record copied under another run's key reports that run's outcome
// as its own unless the reader checks the run ID it names.
func TestFindRun_RejectsEndRecordOfAnotherRun(t *testing.T) {
	t.Parallel()
	f := seedRuns(t)
	ctx := t.Context()
	other, err := f.store.Get(ctx, "datasets/quarry/runs/src/cat/2026-10-21/r2/end.json")
	if err != nil {
		t.Fatalf("get r2 end record: %v", err)
	}
	body, err := io.ReadAll(other)
	iox.DiscardClose(other)
	if err != nil {
		t.Fatalf("read r2 end record: %v", err)
	}
	key := "datasets/quarry/runs/src/cat/2026-10-21/r1/end.json"
	if err := f.store.Delete(ctx, key); err != nil {
		t.Fatalf("delete r1 end record: %v", err)
	}
	if err := f.store.Put(ctx, key, bytes.NewReader(body)); err != nil {
		t.Fatalf("put r2 end record under r1: %v", err)
	}
	run, err := f.reader().FindRun(ctx, Selector{Source: "src", Category: "cat", Day: "2026-10-21"}, "r1")
	if !errors.Is(err, ErrInvalidRun) {
		t.Fatalf("FindRun = %+v, %v; want ErrInvalidRun", run, err)
	}
}

// dropIndex deletes index-complete.json and the first n partition entries of the run.
func (f *fixture) dropIndex(runID, eventType string, n int) {
	f.t.Helper()
	if n > 0 {
		if err := f.store.Delete(f.t.Context(), "datasets/quarry/index-complete.json"); err != nil && !errors.Is(err, lode.ErrNotFound) {
			f.t.Fatal(err)
		}
	}
	keys, err := f.store.List(f.t.Context(), "datasets/quarry/partitions/")
	if err != nil {
		f.t.Fatal(err)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if n > 0 && strings.Contains(k, "/run_id="+runID+"/event_type="+eventType+"/") && (strings.HasSuffix(k, "/manifest.json") || strings.HasSuffix(k, "/reference")) {
			n--
			if err := f.store.Delete(f.t.Context(), k); err != nil {
				f.t.Fatal(err)
			}
		}
	}
	if n != 0 {
		f.t.Fatalf("%d partition entries of %s too few", n, runID)
	}
}

// A run's events and artifacts read completely whatever its partition index
// omits, with or without an end record, and another run's never appear.
func TestReadEvents_IncompleteIndex(t *testing.T) {
	t.Parallel()
	item, complete := types.EventTypeItem, types.EventTypeRunComplete
	for name, end := range map[string]*qlode.RunEnd{"ended": ended(types.OutcomeSuccess, complete), "unterminated": nil} {
		for _, lost := range []int{0, 1, 3} {
			t.Run(fmt.Sprintf("%s, %d lost", name, lost), func(t *testing.T) {
				f := newFixture(t)
				f.write(runSpec{"src", "cat", "2026-10-21", "r1", []types.EventType{item, item, item, complete}, end})
				f.write(runSpec{"src", "cat", "2026-10-21", "r10", []types.EventType{item}, nil})
				f.dropIndex("r1", "item", lost)
				r := f.reader()
				p, err := r.ListRuns(t.Context(), Selector{}, ListOptions{})
				if err != nil {
					t.Fatal(err)
				}
				run := p.Runs[0]
				if want := end == nil; (run.State == StateUnterminated) != want {
					t.Errorf("state = %s, want unterminated = %t", run.State, want)
				}
				evs, err := r.ReadEvents(t.Context(), run)
				if err != nil || len(evs) != 4 {
					t.Fatalf("events = %d, %v; want 4", len(evs), err)
				}
				for i, e := range evs {
					if intOf(e["seq"]) != int64(i+1) || e["run_id"] != "r1" {
						t.Errorf("event %d = %v", i, e)
					}
				}
			})
		}
	}
}

// An artifact without its partition manifest is listed.
func TestListArtifacts_IncompleteIndex(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	spec := runSpec{"src", "cat", "2026-10-21", "r1", nil, nil}
	f.writeRun(spec, []chunkRecord{{artifactID: "a1", seq: 1, isLast: true, data: []byte("x")}}, &types.EventEnvelope{
		ContractVersion: types.ContractVersion, EventID: "e1", RunID: "r1", Seq: 1, Type: types.EventTypeArtifact,
		Ts: "2026-10-21T01:00:00Z", Attempt: 1, Payload: map[string]any{"artifact_id": "a1", "name": "a", "content_type": "t", "size_bytes": 1},
	})
	r := f.reader()
	p, err := r.ListRuns(t.Context(), Selector{}, ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f.dropIndex("r1", "artifact", 2)
	got, err := r.ListArtifacts(t.Context(), p.Runs[0])
	if err != nil || len(got) != 1 || got[0].ArtifactID != "a1" || got[0].SizeBytes != 1 {
		t.Fatalf("artifacts = %+v, %v; want a1 of one byte", got, err)
	}
	if _, rd, err := r.OpenArtifact(t.Context(), p.Runs[0], "a1"); err != nil {
		t.Fatalf("OpenArtifact: %v", err)
	} else if b, err := io.ReadAll(rd); err != nil || string(b) != "x" {
		t.Fatalf("bytes = %q, %v", b, err)
	}
}

type concurrencyMeterStore struct {
	lode.RangeStore
	inFlight  atomic.Int64
	peak      atomic.Int64
	startGets atomic.Int64
}

func (s *concurrencyMeterStore) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	if strings.HasSuffix(path, "/start.json") {
		s.startGets.Add(1)
	}
	cur := s.inFlight.Add(1)
	for {
		old := s.peak.Load()
		if cur <= old || s.peak.CompareAndSwap(old, cur) {
			break
		}
	}
	time.Sleep(250 * time.Microsecond)
	defer s.inFlight.Add(-1)
	return s.RangeStore.Get(ctx, path)
}

func TestListRuns_ConcurrentPrefetchAndBoundedLookahead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	mem := lode.NewMemory()
	day := time.Date(2026, 10, 21, 1, 0, 0, 0, time.UTC)
	for i := range 48 {
		runID := fmt.Sprintf("r-%03d", i)
		cfg := qlode.Config{Dataset: "quarry", Source: "src", Category: "cat", Day: "2026-10-21", RunID: runID}
		c, err := qlode.NewLodeClientWithFactory(ctx, cfg, lode.Use(mem))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.WriteStartRecord(ctx, &types.RunMeta{RunID: runID, Attempt: 1}, day, nil); err != nil {
			t.Fatal(err)
		}
		outcome := types.OutcomeSuccess
		term := types.EventTypeRunComplete
		if i%2 == 1 {
			outcome = types.OutcomeScriptError
			term = types.EventTypeRunError
		}
		if err := c.WriteEndRecord(ctx, qlode.RunEnd{EndedAt: day.Add(time.Minute), Outcome: outcome, Terminal: term, EventCount: 1}); err != nil {
			t.Fatal(err)
		}
	}

	meter := &concurrencyMeterStore{RangeStore: mem}
	rd, err := New("quarry", lode.Use[lode.RangeStore](meter))
	if err != nil {
		t.Fatal(err)
	}
	page, err := rd.ListRuns(ctx, Selector{Source: "src"}, ListOptions{State: StateFailed, Limit: 3})
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	if got := fmt.Sprint(runIDs(page)); got != "[r-001 r-003 r-005]" {
		t.Fatalf("page runs = %s, want [r-001 r-003 r-005]", got)
	}
	if page.Next != "datasets/quarry/runs/src/cat/2026-10-21/r-005/start.json" {
		t.Fatalf("page.Next = %q", page.Next)
	}
	if peak := meter.peak.Load(); peak < 2 || peak > runReadConcurrency {
		t.Fatalf("peak in-flight Gets = %d, want [2..%d]", peak, runReadConcurrency)
	}
	if startGets := meter.startGets.Load(); startGets >= 48 {
		t.Fatalf("startGets = %d, want bounded early stop (< 48)", startGets)
	}
}
