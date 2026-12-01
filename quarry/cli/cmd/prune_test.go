package cmd

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pithecene/quarry/internal/testutil"
	"github.com/pithecene/quarry/retention"
)

func runPrune(t *testing.T, root string, args ...string) (retention.Report, error) {
	t.Helper()
	out, err := runCLI(t, append([]string{"prune", "--format", "json", "--storage-backend", "fs", "--storage-path", root}, args...)...)
	var report retention.Report
	if out != "" {
		if jerr := json.Unmarshal([]byte(out), &report); jerr != nil {
			t.Fatalf("decode %q: %v", out, jerr)
		}
	}
	return report, err
}

func TestPrune_DryRunThenRemove(t *testing.T) {
	testutil.Serial(t, "runCLI swaps the process-wide os.Stdout")
	root := t.TempDir()
	writeFSRun(t, root, "run-a")
	writeFSRun(t, root, "run-b") // commits last and holds the head

	dry, err := runPrune(t, root, "--succeeded-days", "0", "--dry-run")
	if err != nil || !dry.DryRun || dry.RunsPruned != 1 || dry.RunsKept != 1 {
		t.Fatalf("dry run = %+v, err = %v", dry, err)
	}
	listed, err := runListCLI(t, "runs", "--format", "json", "--storage-backend", "fs", "--storage-path", root)
	if err != nil || !strings.Contains(listed, `"run-a"`) {
		t.Fatalf("dry run removed a run: %v %s", err, listed)
	}

	got, err := runPrune(t, root, "--succeeded-days", "0")
	if err != nil || got.RunsPruned != 1 || got.Runs[0].RunID != "run-a" || got.Runs[1].Kept == "" {
		t.Fatalf("prune = %+v, err = %v", got, err)
	}
	listed, err = runListCLI(t, "runs", "--format", "json", "--storage-backend", "fs", "--storage-path", root)
	if err != nil || strings.Contains(listed, `"run-a"`) || !strings.Contains(listed, `"run-b"`) {
		t.Fatalf("list runs after prune: %v %s", err, listed)
	}
}

func TestPrune_UnsetAgeKeepsRuns(t *testing.T) {
	testutil.Serial(t, "runCLI swaps the process-wide os.Stdout")
	root := t.TempDir()
	writeFSRun(t, root, "run-a")
	got, err := runPrune(t, root, "--failed-days", "0", "--dry-run")
	if err != nil || got.RunsScanned != 1 || got.NotDue != 1 || len(got.Runs) != 0 {
		t.Fatalf("prune = %+v, err = %v", got, err)
	}
}

func TestPrune_Errors(t *testing.T) {
	testutil.Serial(t, "runCLI swaps the process-wide os.Stdout")
	root := t.TempDir()
	cases := map[string][]string{
		"no state":               {"prune", "--storage-backend", "fs", "--storage-path", root},
		"unterminated too young": {"prune", "--storage-backend", "fs", "--storage-path", root, "--unterminated-days", "0"},
		"run without day":        {"prune", "--storage-backend", "fs", "--storage-path", root, "--failed-days", "1", "--run-id", "r"},
		"empty run id":           {"prune", "--storage-backend", "fs", "--storage-path", root, "--failed-days", "1", "--source", "demo", "--category", "default", "--day", "2026-10-22", "--run-id", ""},
		"negative days":          {"prune", "--storage-backend", "fs", "--storage-path", root, "--succeeded-days", "-9223372036854775808"},
		"overflowing days":       {"prune", "--storage-backend", "fs", "--storage-path", root, "--failed-days", "9223372036854775807"},
		"empty source":           {"prune", "--storage-backend", "fs", "--storage-path", root, "--failed-days", "1", "--source", ""},
	}
	for name, args := range cases {
		if _, err := runCLI(t, args...); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	// An empty run ID is refused before anything is read, so the run remains.
	writeFSRun(t, root, "run-a")
	writeFSRun(t, root, "run-b")
	if _, err := runCLI(t, "prune", "--storage-backend", "fs", "--storage-path", root, "--succeeded-days", "0", "--source", "demo", "--category", "default", "--day", "2026-10-22", "--run-id", ""); err == nil || !strings.Contains(err.Error(), "--run-id must not be empty") {
		t.Fatalf("err = %v", err)
	}
	if listed, err := runListCLI(t, "runs", "--format", "json", "--storage-backend", "fs", "--storage-path", root); err != nil || !strings.Contains(listed, `"run-a"`) {
		t.Fatalf("run removed: %v %s", err, listed)
	}
}

// Options the prune refuses before reading anything give the plain reason:
// no report, and no advice to rerun, since a rerun is refused again.
func TestPrune_InvalidOptionsGiveThePlainReason(t *testing.T) {
	testutil.Serial(t, "runCLI swaps the process-wide os.Stdout")
	root := t.TempDir()
	cases := map[string]struct {
		args []string
		want string
	}{
		"no state":               {nil, "no run state is selected"},
		"unterminated too young": {[]string{"--unterminated-days", "0"}, "the unterminated age must be at least"},
		"run without day":        {[]string{"--failed-days", "1", "--run-id", "r"}, "a run ID requires its source, category, and day"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			out, err := runCLI(t, append([]string{"prune", "--format", "json", "--storage-backend", "fs", "--storage-path", root}, tc.args...)...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "rerun") {
				t.Errorf("err = %v, advises a rerun", err)
			}
			if out != "" {
				t.Errorf("printed a report for refused options: %s", out)
			}
		})
	}
}

// --progress writes to stderr only: stdout is byte for byte the same in each
// output format, and no progress line names a run or the storage path.
func TestPrune_ProgressGoesToStderr(t *testing.T) {
	testutil.Serial(t, "runCLI swaps the process-wide os.Stdout and os.Stderr")
	root := t.TempDir()
	writeFSRun(t, root, "run-a")
	writeFSRun(t, root, "run-b")
	base := []string{"prune", "--storage-backend", "fs", "--storage-path", root, "--succeeded-days", "0", "--dry-run"}

	for _, format := range []string{"json", "yaml"} {
		args := append(slices.Clone(base), "--format", format)
		var plain, observed string
		var plainErr, observedErr error
		quiet := captureStderr(t, func() { plain, plainErr = runCLI(t, args...) })
		logged := captureStderr(t, func() { observed, observedErr = runCLI(t, append(args, "--progress")...) })
		if plainErr != nil || observedErr != nil {
			t.Fatalf("%s: prune errors: without progress %v, with progress %v", format, plainErr, observedErr)
		}
		if plain == "" || plain != observed {
			t.Fatalf("%s: stdout with --progress differs:\nwithout %q\nwith    %q", format, plain, observed)
		}
		if strings.Contains(quiet, "prune:") {
			t.Fatalf("%s: stderr without --progress holds progress: %q", format, quiet)
		}
		for _, want := range []string{
			"prune: discovery started: examined 0 of ? runs",
			"prune: runs progress: examined 1 of 2 runs",
			"prune: runs finished: examined 2 of 2 runs, 0 not due, would prune 1, kept 1, 0 missing when read, 0 orphaned end records",
			"prune: end-records completed: examined 2 of 2 runs",
		} {
			if !strings.Contains(logged, want) {
				t.Errorf("%s: stderr lacks %q:\n%s", format, want, logged)
			}
		}
		if strings.Contains(logged, "run-a") || strings.Contains(logged, "run-b") || strings.Contains(logged, root) {
			t.Errorf("%s: progress names a run or the storage path:\n%s", format, logged)
		}
	}
}

func TestPruneProgressLine_SaysWouldPruneOnlyInADryRun(t *testing.T) {
	t.Parallel()
	p := retention.Progress{Kind: retention.ProgressRuns, Phase: retention.PhaseRuns, Candidates: retention.UnknownCandidates, Pruned: 2}
	if line := pruneProgressLine(p); !strings.Contains(line, "pruned 2") || !strings.Contains(line, "of ? runs") {
		t.Fatalf("real prune line = %q", line)
	}
	p.DryRun = true
	if line := pruneProgressLine(p); !strings.Contains(line, "would prune 2") {
		t.Fatalf("dry-run line = %q", line)
	}
	p.Kind, p.Status, p.Err = retention.ProgressFinished, retention.StatusFailed, errors.New("secret endpoint https://key@host")
	if line := pruneProgressLine(p); !strings.Contains(line, "prune: runs failed: ") || strings.Contains(line, "secret") {
		t.Fatalf("failed line = %q", line)
	}
}

// Every line names the phase and the event and ends with the counts and the
// elapsed time.
func TestPruneProgressLine_HoldsEveryField(t *testing.T) {
	t.Parallel()
	base := retention.Progress{Phase: retention.PhaseRuns, DryRun: true, Candidates: 9, Examined: 5, Scanned: 3, Missing: 2, NotDue: 1, Pruned: 1, Kept: 1, OrphanEndRecords: 4, Elapsed: 1500 * time.Millisecond}
	counts := "examined 5 of 9 runs, 1 not due, would prune 1, kept 1, 2 missing when read, 4 orphaned end records (1.5s)"
	cases := []struct {
		kind   retention.ProgressKind
		status retention.Status
		want   string
	}{
		{retention.ProgressPhaseStarted, "", "prune: runs started: " + counts},
		{retention.ProgressRuns, "", "prune: runs progress: " + counts},
		{retention.ProgressPhaseFinished, "", "prune: runs finished: " + counts},
		{retention.ProgressFinished, retention.StatusCanceled, "prune: runs canceled: " + counts},
	}
	for _, tc := range cases {
		t.Run(string(tc.kind), func(t *testing.T) {
			p := base
			p.Kind, p.Status = tc.kind, tc.status
			if got := pruneProgressLine(p); got != tc.want {
				t.Errorf("line = %q, want %q", got, tc.want)
			}
		})
	}
}
