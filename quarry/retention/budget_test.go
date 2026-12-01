package retention

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/maintain"

	"github.com/pithecene/quarry/iox"
	qlode "github.com/pithecene/quarry/lode"
	"github.com/pithecene/quarry/reader"
	"github.com/pithecene/quarry/types"
)

// simulatedPageSize is the keys one S3 ListObjectsV2 response holds. The
// memory store returns a listing whole, so pages are simulated from the keys
// a List returned.
const simulatedPageSize = 1000

// phaseFrames names the prune phase that issued a store call by the first of
// these functions, in this order, found anywhere on its stack. A function
// precedes each function that calls it, and headsUnchanged precedes the
// volumeHeads it calls, so a nested call takes its own phase. A call whose
// stack holds none of them ran on a goroutine that a phase started, such as
// Lode's prefetching manifest loads, and inherits the phase of the last
// attributed call; the prune runs its phases one after another, so that is
// the phase that started it.
var phaseFrames = []struct{ frame, phase string }{
	{"quarry/retention.(*pruner).sweepVolumes", "sweep-artifacts"},
	{"quarry/retention.(*pruner).previewVolumes", "volume-preview"},
	{"quarry/retention.(*pruner).headsUnchanged", "volume-heads-again"},
	{"quarry/retention.(*pruner).volumeHeads", "volume-heads"},
	{"quarry/retention.(*pruner).indexEntries", "artifact-entries"},
	{"quarry/retention.(*pruner).sidecarPaths", "sidecars"},
	{"quarry/lode.(*Inventory).RunSnapshots", "inventory"},
	{"quarry/retention.(*pruner).expire", "expiry-preview"},
	{"quarry/retention.(*pruner).keys", "run-keys"},
	{"quarry/retention.(*pruner).prune", "run-records"},
	{"quarry/retention.newPruner", "open"},
	{"quarry/retention.Prune", "sweep-dataset"},
}

// phaseOrder is the order the phases run in, for reports.
var phaseOrder = []string{
	"open", "run-keys", "run-records", "expiry-preview", "inventory", "volume-heads",
	"volume-preview", "volume-heads-again", "artifact-entries", "sidecars", "sweep-dataset", "sweep-artifacts",
}

// phaseOf names the phase of the calling store method from its stack, and
// whether the stack named it rather than the last attributed call.
func phaseOf() (string, bool) {
	var pcs [64]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(3, pcs[:])])
	var stack []string
	for {
		f, more := frames.Next()
		stack = append(stack, f.Function)
		if !more {
			break
		}
	}
	for _, pf := range phaseFrames {
		if slices.ContainsFunc(stack, func(fn string) bool { return strings.Contains(fn, pf.frame) }) {
			return pf.phase, true
		}
	}
	return "", false
}

// phaseStats is one phase's store calls. Calls are logical calls at the store
// interface. Transport attempts do not apply to the memory store, which makes
// none, and a simulated List page is not an attempt either.
type phaseStats struct {
	Calls      map[string]int64 // by operation
	NotFound   map[string]int64 // calls that found nothing, by operation
	Prefixes   map[string]int64 // listings as "<operation> <prefix>", with their calls
	ListedKeys int64
	ListPages  int64 // simulated: ⌈keys / 1,000⌉, at least 1 per List
	ReadBytes  int64
	PutBytes   int64
	Inherited  int64 // calls attributed by sequence, not by stack
	CallTime   time.Duration
}

func newPhaseStats() *phaseStats {
	return &phaseStats{Calls: map[string]int64{}, NotFound: map[string]int64{}, Prefixes: map[string]int64{}}
}

// budgetMeter wraps a store and attributes every call to a prune phase. It
// cancels the prune's context once it has seen cancelAfter calls, when set,
// so a bounded run's partial counts can be read.
type budgetMeter struct {
	inner lode.RangeStore

	mu     sync.Mutex
	phases map[string]*phaseStats
	last   string

	inFlight, peak atomic.Int64
	calls          atomic.Int64
	cancelAfter    int64
	cancel         context.CancelFunc
}

func newBudgetMeter(inner lode.RangeStore) *budgetMeter {
	return &budgetMeter{inner: inner, phases: map[string]*phaseStats{}}
}

// snapshot copies the phases measured so far and the peak of concurrent calls.
func (m *budgetMeter) snapshot() pruneBudget {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := pruneBudget{Phases: map[string]phaseStats{}, PeakInFlight: m.peak.Load()}
	for name, s := range m.phases {
		c := *s
		c.Calls, c.NotFound, c.Prefixes = maps.Clone(s.Calls), maps.Clone(s.NotFound), maps.Clone(s.Prefixes)
		out.Phases[name] = c
	}
	return out
}

// call runs one store call, timing it and recording it under its phase.
func (m *budgetMeter) call(op, key string, fn func() error) *phaseStats {
	phase, named := phaseOf()
	if n := m.calls.Add(1); m.cancel != nil && n >= m.cancelAfter {
		m.cancel()
	}
	cur := m.inFlight.Add(1)
	for p := m.peak.Load(); cur > p && !m.peak.CompareAndSwap(p, cur); p = m.peak.Load() {
	}
	start := time.Now()
	err := fn()
	elapsed := time.Since(start)
	m.inFlight.Add(-1)

	m.mu.Lock()
	defer m.mu.Unlock()
	if named {
		m.last = phase
	} else {
		phase = m.last
	}
	s := m.phases[phase]
	if s == nil {
		s = newPhaseStats()
		m.phases[phase] = s
	}
	s.Calls[op]++
	s.CallTime += elapsed
	if !named {
		s.Inherited++
	}
	if errors.Is(err, lode.ErrNotFound) {
		s.NotFound[op]++
	}
	if op == "List" || op == "ListPrefixes" {
		s.Prefixes[op+" "+key]++
	}
	return s
}

// add adds n to one counter of a phase under the meter's lock.
func (m *budgetMeter) add(field *int64, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	*field += n
}

func (m *budgetMeter) Put(ctx context.Context, path string, r io.Reader) error {
	body := &countingReader{r: r}
	var err error
	s := m.call("Put", path, func() error {
		err = m.inner.Put(ctx, path, body)
		return err
	})
	m.add(&s.PutBytes, body.n)
	return err
}

func (m *budgetMeter) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	var rc io.ReadCloser
	var err error
	s := m.call("Get", path, func() error {
		rc, err = m.inner.Get(ctx, path)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &meteredBody{rc: rc, meter: m, stats: s}, nil
}

func (m *budgetMeter) Exists(ctx context.Context, path string) (bool, error) {
	var ok bool
	var err error
	s := m.call("Exists", path, func() error {
		ok, err = m.inner.Exists(ctx, path)
		return err
	})
	// The memory store reports an absent key as false without an error.
	if err == nil && !ok {
		m.mu.Lock()
		s.NotFound["Exists"]++
		m.mu.Unlock()
	}
	return ok, err
}

func (m *budgetMeter) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	var err error
	s := m.call("List", prefix, func() error {
		keys, err = m.inner.List(ctx, prefix)
		return err
	})
	m.add(&s.ListedKeys, int64(len(keys)))
	m.add(&s.ListPages, int64(1+max(len(keys)-1, 0)/simulatedPageSize))
	return keys, err
}

func (m *budgetMeter) ListPrefixes(ctx context.Context, prefix string) ([]string, error) {
	pl, ok := m.inner.(lode.PrefixLister)
	if !ok {
		return nil, errors.New("budget meter: inner store does not list prefixes")
	}
	var out []string
	var err error
	s := m.call("ListPrefixes", prefix, func() error {
		out, err = pl.ListPrefixes(ctx, prefix)
		return err
	})
	m.add(&s.ListedKeys, int64(len(out)))
	return out, err
}

func (m *budgetMeter) Delete(ctx context.Context, path string) error {
	return m.callErr("Delete", path, func() error { return m.inner.Delete(ctx, path) })
}

func (m *budgetMeter) CompareAndSwap(ctx context.Context, path, expected, replacement string) error {
	return m.callErr("CompareAndSwap", path, func() error { return m.inner.CompareAndSwap(ctx, path, expected, replacement) })
}

func (m *budgetMeter) ReadRange(ctx context.Context, path string, offset, length int64) ([]byte, error) {
	var data []byte
	var err error
	s := m.call("ReadRange", path, func() error {
		data, err = m.inner.ReadRange(ctx, path, offset, length)
		return err
	})
	m.add(&s.ReadBytes, int64(len(data)))
	return data, err
}

func (m *budgetMeter) ReaderAt(ctx context.Context, path string) (io.ReaderAt, error) {
	var ra io.ReaderAt
	var err error
	m.call("ReaderAt", path, func() error {
		ra, err = m.inner.ReaderAt(ctx, path)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &meteredReaderAt{ra: ra, meter: m, path: path}, nil
}

// meteredReaderAt records each ReadAt as a call of the phase that issues it.
type meteredReaderAt struct {
	ra    io.ReaderAt
	meter *budgetMeter
	path  string
}

func (r *meteredReaderAt) ReadAt(p []byte, off int64) (int, error) {
	var n int
	var err error
	s := r.meter.call("ReadAt", r.path, func() error {
		n, err = r.ra.ReadAt(p, off)
		return err
	})
	r.meter.add(&s.ReadBytes, int64(n))
	return n, err
}

func (m *budgetMeter) callErr(op, path string, fn func() error) error {
	var err error
	m.call(op, path, func() error {
		err = fn()
		return err
	})
	return err
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// meteredBody counts the bytes read from a Get's body into its phase.
type meteredBody struct {
	rc    io.ReadCloser
	meter *budgetMeter
	stats *phaseStats
}

func (b *meteredBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	b.meter.add(&b.stats.ReadBytes, int64(n))
	return n, err
}

func (b *meteredBody) Close() error { return b.rc.Close() }

// pruneBudget is one prune's measured store calls by phase.
type pruneBudget struct {
	Phases       map[string]phaseStats
	PeakInFlight int64
	Wall         time.Duration
}

func (b pruneBudget) total(op string) int64 {
	var n int64
	for _, s := range b.Phases {
		n += s.Calls[op]
	}
	return n
}

func (b pruneBudget) mutations() int64 {
	return b.total("Put") + b.total("Delete") + b.total("CompareAndSwap")
}

// datasetWideLists returns, by phase, each List whose prefix spans the whole
// dataset rather than one run's partition or records.
func (b pruneBudget) datasetWideLists() map[string][]string {
	out := map[string][]string{}
	for name, s := range b.Phases {
		for listing := range s.Prefixes {
			if datasetWide(listedPrefix(listing)) {
				out[name] = append(out[name], listing)
			}
		}
		slices.Sort(out[name])
	}
	return out
}

var datasetWidePrefixes = []string{
	"datasets/quarry/", "datasets/quarry/segments/", "datasets/quarry/partitions/", "datasets/quarry/expired/",
	"artifacts/quarry/",
}

func datasetWide(prefix string) bool { return slices.Contains(datasetWidePrefixes, prefix) }

// listedPrefix is the prefix of a listing recorded as "<operation> <prefix>".
func listedPrefix(listing string) string {
	_, prefix, _ := strings.Cut(listing, " ")
	return prefix
}

func (b pruneBudget) String() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "wall=%s peakInFlight=%d mutations=%d", b.Wall.Round(time.Microsecond), b.PeakInFlight, b.mutations())
	for _, name := range phaseOrder {
		s, ok := b.Phases[name]
		if !ok {
			continue
		}
		fmt.Fprintf(&sb, "\n  %-16s calls=%v notFound=%v keys=%d pages(simulated)=%d read=%dB put=%dB inherited=%d time=%s",
			name, s.Calls, s.NotFound, s.ListedKeys, s.ListPages, s.ReadBytes, s.PutBytes, s.Inherited, s.CallTime.Round(time.Microsecond))
		for _, p := range slices.Sorted(maps.Keys(s.Prefixes)) {
			fmt.Fprintf(&sb, "\n    %s ×%d", p, s.Prefixes[p])
		}
	}
	return sb.String()
}

// measurePrune runs one prune through a fresh meter over store.
func measurePrune(ctx context.Context, store lode.RangeStore, opts Options, cancelAfter int64) (Report, pruneBudget, error) {
	m := newBudgetMeter(store)
	if cancelAfter > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		m.cancelAfter, m.cancel = cancelAfter, cancel
	}
	start := time.Now()
	report, err := Prune(ctx, "quarry", func() (lode.RangeStore, error) { return m, nil }, opts)
	budget := m.snapshot()
	budget.Wall = time.Since(start)
	return report, budget, err
}

// fixtureKind is how a fixture's snapshots are stored.
type fixtureKind string

const (
	// kindModern is the index-complete form the current writer produces.
	kindModern fixtureKind = "modern"
	// kindMigrated is a legacy form that maintain.MigrateIndexFirst upgraded,
	// keeping every legacy partition manifest copy.
	kindMigrated fixtureKind = "migrated"
	// kindUnmigrated is the legacy form left as it is: the fallback control.
	kindUnmigrated fixtureKind = "unmigrated"
)

var (
	canonicalManifestKey  = regexp.MustCompile(`^datasets/quarry/segments/([^/]+)/manifest\.json$`)
	partitionReferenceKey = regexp.MustCompile(`^datasets/quarry/partitions/.+/segments/([^/]+)/reference$`)
)

// toKind converts the fixture's store from the modern form to kind.
func (f *fixture) toKind(kind fixtureKind) {
	f.t.Helper()
	if kind == kindModern {
		return
	}
	f.downgrade()
	if kind == kindUnmigrated {
		return
	}
	if _, err := maintain.MigrateIndexFirst(f.t.Context(), lode.Use[lode.Store](f.store), "quarry"); err != nil {
		f.t.Fatalf("MigrateIndexFirst: %v", err)
	}
}

// downgrade rewrites every snapshot as a format 1.2.0 writer left it: a
// canonical manifest without the publication protocol, a manifest copy in
// each partition in place of its reference, and no index-complete marker.
func (f *fixture) downgrade() {
	f.t.Helper()
	ctx := f.t.Context()
	keys, err := f.store.List(ctx, "datasets/quarry/")
	if err != nil {
		f.t.Fatal(err)
	}
	slices.Sort(keys)
	legacy := map[string][]byte{}
	for _, k := range keys {
		if m := canonicalManifestKey.FindStringSubmatch(k); m != nil {
			legacy[m[1]] = f.rewriteLegacy(k)
		}
	}
	for _, k := range keys {
		m := partitionReferenceKey.FindStringSubmatch(k)
		if m == nil {
			continue
		}
		raw, ok := legacy[m[1]]
		if !ok {
			f.t.Fatalf("reference %s has no canonical manifest", k)
		}
		f.replace(strings.TrimSuffix(k, "reference")+"manifest.json", raw)
		if err := f.store.Delete(ctx, k); err != nil {
			f.t.Fatal(err)
		}
	}
	if err := f.store.Delete(ctx, "datasets/quarry/index-complete.json"); err != nil && !errors.Is(err, lode.ErrNotFound) {
		f.t.Fatal(err)
	}
}

// rewriteLegacy rewrites the manifest at key as format 1.2.0 and returns it.
func (f *fixture) rewriteLegacy(key string) []byte {
	f.t.Helper()
	rc, err := f.store.Get(f.t.Context(), key)
	if err != nil {
		f.t.Fatal(err)
	}
	var m map[string]any
	err = json.NewDecoder(rc).Decode(&m)
	iox.DiscardClose(rc)
	if err != nil {
		f.t.Fatal(err)
	}
	m["format_version"] = "1.2.0"
	delete(m, "publication_protocol")
	delete(m, "partition_index")
	raw, err := json.Marshal(m)
	if err != nil {
		f.t.Fatal(err)
	}
	f.replace(key, raw)
	return raw
}

func (f *fixture) replace(key string, raw []byte) {
	f.t.Helper()
	if err := f.store.Delete(f.t.Context(), key); err != nil && !errors.Is(err, lode.ErrNotFound) {
		f.t.Fatal(err)
	}
	if err := f.store.Put(f.t.Context(), key, bytes.NewReader(raw)); err != nil {
		f.t.Fatal(err)
	}
}

// contents returns every key of the store with its bytes.
func (f *fixture) contents() map[string]string {
	f.t.Helper()
	out := map[string]string{}
	for _, prefix := range []string{"datasets/", "artifacts/"} {
		keys, err := f.store.List(f.t.Context(), prefix)
		if err != nil && !errors.Is(err, lode.ErrNotFound) {
			f.t.Fatal(err)
		}
		for _, k := range keys {
			rc, err := f.store.Get(f.t.Context(), k)
			if err != nil {
				f.t.Fatal(err)
			}
			raw, err := io.ReadAll(rc)
			iox.DiscardClose(rc)
			if err != nil {
				f.t.Fatal(err)
			}
			out[k] = string(raw)
		}
	}
	return out
}

// dueAge selects the runs on oldDay and none on recentDay.
var dueAge = days(40)

// targetSelector names the one run that the fixed-run fixtures prune.
var targetSelector = reader.Selector{Source: "target", Category: "cat", Day: oldDay}

// targetConfig is the run that targetSelector and RunID "t1" name.
var targetConfig = qlode.Config{Dataset: "quarry", Source: "target", Category: "cat", Day: oldDay, RunID: "t1"}

// writeFixedRunFixture writes one due run with a sidecar file and an artifact,
// then unrelated runs that are not due, under other selectors, then a run
// that holds the head.
func writeFixedRunFixture(f *fixture, unrelated int) {
	f.write(runSpec{source: "target", runID: "t1", day: oldDay, outcome: types.OutcomeSuccess, artifacts: 1})
	for i := range unrelated {
		f.write(runSpec{source: fmt.Sprintf("u%03d", i), runID: fmt.Sprintf("u%03d", i), day: recentDay, outcome: types.OutcomeSuccess})
	}
	f.write(runSpec{source: "head", runID: "h1", day: recentDay, outcome: types.OutcomeSuccess})
}

// writeEligibleFixture writes total runs, each with a sidecar file and one
// artifact, so the stored workload is the same for any eligible count. The
// first eligible runs are old enough to be due; the last holds the head.
func writeEligibleFixture(f *fixture, total, eligible int) {
	for i := range total {
		day := recentDay
		if i < eligible {
			day = oldDay
		}
		f.write(runSpec{source: "src", runID: fmt.Sprintf("r%03d", i), day: day, outcome: types.OutcomeSuccess, artifacts: 1})
	}
}

// runDecision is what a dry run decided for one run, without the instant.
type runDecision struct {
	RunID                                                     string
	Pruned                                                    bool
	Kept                                                      string
	Snapshots, Objects, SidecarObjects, Volumes, IndexEntries int
}

func decisions(r Report) []runDecision {
	out := make([]runDecision, 0, len(r.Runs))
	for _, run := range r.Runs {
		out = append(out, runDecision{run.RunID, run.Pruned, run.Kept, run.Snapshots, run.Objects, run.SidecarObjects, run.Volumes, run.IndexEntries})
	}
	return out
}

// dryRun measures a dry run of opts on f and checks that it changes nothing.
func (f *fixture) dryRun(opts Options) (Report, pruneBudget) {
	f.t.Helper()
	opts.DryRun, opts.Now = true, now
	before := f.contents()
	report, budget, err := measurePrune(f.t.Context(), f.store, opts, 0)
	if err != nil {
		f.t.Fatalf("Prune: %v", err)
	}
	if n := budget.mutations(); n != 0 {
		f.t.Errorf("dry run issued %d mutating calls", n)
	}
	if !maps.Equal(before, f.contents()) {
		f.t.Error("dry run changed the store")
	}
	return report, budget
}

// samePhaseCalls reports the phases whose calls or listed keys differ.
func samePhaseCalls(a, b pruneBudget) []string {
	var diff []string
	for _, name := range phaseOrder {
		x, y := a.Phases[name], b.Phases[name]
		if !maps.Equal(x.Calls, y.Calls) || x.ListedKeys != y.ListedKeys || !maps.Equal(x.NotFound, y.NotFound) {
			diff = append(diff, fmt.Sprintf("%s: calls %v → %v, keys %d → %d", name, x.Calls, y.Calls, x.ListedKeys, y.ListedKeys))
		}
	}
	return diff
}

// outsideRun returns each listing, List or ListPrefixes, of every phase of a
// prune without a sweep whose prefix lies outside the directories one located
// run may list: its selector's run records, its partition, and its artifact
// directory.
func outsideRun(b pruneBudget, sel reader.Selector, cfg qlode.Config) []string {
	allowed := []string{
		qlode.RunRecordPrefix("quarry", sel.Source, sel.Category, sel.Day),
		"datasets/quarry/partitions/" + qlode.PartitionPrefix(cfg),
		qlode.RunArtifactDir(cfg),
	}
	var out []string
	for name, s := range b.Phases {
		for listing := range s.Prefixes {
			prefix := listedPrefix(listing)
			if !slices.ContainsFunc(allowed, func(a string) bool { return strings.HasPrefix(prefix, a) }) {
				out = append(out, name+": "+listing)
			}
		}
	}
	slices.Sort(out)
	return out
}

var budgetKinds = []fixtureKind{kindModern, kindMigrated, kindUnmigrated}

// TestPruneRequestBudget_FixedRunAcrossDatasetSizes dry-runs the prune of one
// located run while the dataset holds more unrelated runs under other
// selectors. On an index-complete dataset, modern or migrated, no phase's
// calls or listed keys grow with them, and every listing stays within the
// run's selector, partition, and artifact directory. The unmigrated control
// takes the unfiltered inventory, which lists the dataset.
func TestPruneRequestBudget_FixedRunAcrossDatasetSizes(t *testing.T) {
	t.Parallel()
	sizes := []int{4, 16}
	opts := Options{Selector: targetSelector, RunID: "t1", Policy: Policy{Succeeded: dueAge}}
	// The modern form's decisions, which every form must repeat, are read
	// before any subtest, so a filtered subtest compares against them too.
	baseline := newFixture(t)
	writeFixedRunFixture(baseline, sizes[0])
	modern, _ := baseline.dryRun(opts)
	want := decisions(modern)
	if len(want) != 1 || !want[0].Pruned || want[0].Kept != "" {
		t.Fatalf("modern decisions %+v, want t1 pruned", want)
	}
	for _, kind := range budgetKinds {
		t.Run(string(kind), func(t *testing.T) {
			budgets := make([]pruneBudget, len(sizes))
			for i, n := range sizes {
				f := newFixture(t)
				writeFixedRunFixture(f, n)
				f.toKind(kind)
				report, budget := f.dryRun(opts)
				t.Logf("%s unrelated=%d: %s", kind, n, budget)
				if got := decisions(report); !slices.Equal(got, want) {
					t.Errorf("%s unrelated=%d: decisions %+v, want %+v", kind, n, got, want)
				}
				budgets[i] = budget
			}
			checkFixedRunGrowth(t, kind, budgets[0], budgets[1])
		})
	}
}

// checkFixedRunGrowth holds an index-complete form to the same calls at both
// sizes, with every listing inside the run at each size, and the unmigrated
// control to an inventory that lists the dataset.
func checkFixedRunGrowth(t *testing.T, kind fixtureKind, small, large pruneBudget) {
	t.Helper()
	if kind == kindUnmigrated {
		wide := large.datasetWideLists()
		if large.Phases["inventory"].ListedKeys <= small.Phases["inventory"].ListedKeys || len(wide["inventory"]) == 0 {
			t.Errorf("unmigrated inventory did not list the dataset: %v", wide)
		}
		return
	}
	if diff := samePhaseCalls(small, large); len(diff) > 0 {
		t.Errorf("%s calls grew with unrelated runs: %v", kind, diff)
	}
	for name, b := range map[string]pruneBudget{"small": small, "large": large} {
		if outside := outsideRun(b, targetSelector, targetConfig); len(outside) > 0 {
			t.Errorf("%s %s listings outside the run: %v", kind, name, outside)
		}
	}
}

// indexCompleteBudget is the calls of a whole-policy dry run on an
// index-complete form of writeEligibleFixture: total runs examined, due of
// them due, each with one Volume. The prune opens the dataset and lists the
// run keys once, reads each run's start and end records, and for each due run
// previews the expiry, reads the inventory of its partition, lists its Volume
// directory and probes its one Volume, lists its commit index entries, and
// reads its sidecar files.
func indexCompleteBudget(total, due int64) map[string]map[string]int64 {
	return map[string]map[string]int64{
		"open":             {"Get": 2},
		"run-keys":         {"List": 1},
		"run-records":      {"Get": 2 * total},
		"expiry-preview":   {"List": due, "Get": 4 * due, "Exists": due},
		"inventory":        {"List": due, "Get": 2 * due, "Exists": due},
		"volume-preview":   {"List": 2 * due, "Get": 3 * due},
		"artifact-entries": {"List": due},
		"sidecars":         {"List": due, "Get": due},
	}
}

// TestPruneRequestBudget_EligibleRuns dry-runs a whole-policy prune of a
// dataset whose stored runs are the same and whose due runs vary in number.
// On both index-complete forms every phase makes exactly the calls of
// indexCompleteBudget. On the unmigrated control, the inventory lists the
// dataset once and the canonical manifest keys once for each later due run.
func TestPruneRequestBudget_EligibleRuns(t *testing.T) {
	t.Parallel()
	const total = 16
	for _, kind := range budgetKinds {
		t.Run(string(kind), func(t *testing.T) {
			for _, due := range []int{2, 4, 8} {
				f := newFixture(t)
				writeEligibleFixture(f, total, due)
				f.toKind(kind)
				report, budget := f.dryRun(Options{Policy: Policy{Succeeded: dueAge}})
				t.Logf("%s due=%d: examined=%d due=%d completed=%d %s", kind, due, report.RunsScanned, report.RunsScanned-report.NotDue, report.RunsPruned, budget)
				if report.RunsScanned != total || report.RunsPruned != due || report.RunsKept != 0 {
					t.Errorf("%s due=%d: examined %d pruned %d kept %d", kind, due, report.RunsScanned, report.RunsPruned, report.RunsKept)
				}
				if kind == kindUnmigrated {
					checkUnmigratedInventory(t, budget, due)
					continue
				}
				checkExactBudget(t, fmt.Sprintf("%s due=%d", kind, due), budget, indexCompleteBudget(total, int64(due)))
			}
		})
	}
}

// checkExactBudget requires the phases to make exactly the calls of want.
func checkExactBudget(t *testing.T, name string, b pruneBudget, want map[string]map[string]int64) {
	t.Helper()
	for _, phase := range phaseOrder {
		if got := b.Phases[phase].Calls; !maps.Equal(nonZeroCalls(got), want[phase]) {
			t.Errorf("%s %s calls = %v, want %v", name, phase, got, want[phase])
		}
	}
}

func nonZeroCalls(m map[string]int64) map[string]int64 {
	if len(m) == 0 {
		return nil
	}
	return m
}

// checkUnmigratedInventory requires the control's inventory to list the
// dataset once, from Inventory.first, and the canonical manifest keys once
// for each later due run, from Inventory.refresh.
func checkUnmigratedInventory(t *testing.T, b pruneBudget, due int) {
	t.Helper()
	got := b.Phases["inventory"].Prefixes
	if got["List datasets/quarry/"] != 1 || got["List datasets/quarry/segments/"] != int64(due-1) ||
		got["ListPrefixes datasets/quarry/"] != 0 || got["ListPrefixes datasets/quarry/segments/"] != 0 {
		t.Errorf("unmigrated due=%d inventory lists %v, want datasets/quarry/ once and datasets/quarry/segments/ %d times", due, got, due-1)
	}
}

// TestPruneRequestBudget_UnterminatedRunReadsVolumeHeads dry-runs the prune
// of a due unterminated run with a committed Volume. Its age runs from its
// last write, so the prune reads its Volume heads, and it reads them again
// after it previews the Volume's removal (CONTRACT_LODE.md §Selection).
func TestPruneRequestBudget_UnterminatedRunReadsVolumeHeads(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.write(runSpec{source: "target", runID: "t1", day: oldDay, artifacts: 1})
	f.write(runSpec{source: "head", runID: "h1", day: recentDay, outcome: types.OutcomeSuccess})
	// Snapshot IDs carry the real time of each write, 30 days before now.
	report, budget := f.dryRun(Options{Selector: targetSelector, RunID: "t1", Policy: Policy{Unterminated: days(25)}})
	t.Logf("unterminated: %+v %s", decisions(report), budget)
	if got := decisions(report); len(got) != 1 || !got[0].Pruned || got[0].Volumes != 1 {
		t.Fatalf("decisions %+v, want t1 pruned with its Volume", got)
	}
	// Each read lists the run's Volumes and reads the one Volume's head.
	for _, phase := range []string{"volume-heads", "volume-heads-again"} {
		if got, want := budget.Phases[phase].Calls, map[string]int64{"List": 1, "Get": 1}; !maps.Equal(got, want) {
			t.Errorf("%s calls = %v, want %v", phase, got, want)
		}
	}
	if outside := outsideRun(budget, targetSelector, targetConfig); len(outside) > 0 {
		t.Errorf("listings outside the run: %v", outside)
	}
}

// TestPruneRequestBudget_Sweep measures the sweep of a dry run apart from the
// runs: it lists the dataset, its tombstones, and the artifact namespace, each
// once per prune.
func TestPruneRequestBudget_Sweep(t *testing.T) {
	t.Parallel()
	want := map[string]map[string]int64{
		"sweep-dataset":   {"List datasets/quarry/": 1, "List datasets/quarry/expired/": 1},
		"sweep-artifacts": {"List artifacts/quarry/": 1},
	}
	for _, kind := range budgetKinds {
		t.Run(string(kind), func(t *testing.T) {
			f := newFixture(t)
			writeFixedRunFixture(f, 4)
			f.toKind(kind)
			_, budget := f.dryRun(Options{Selector: targetSelector, RunID: "t1", Policy: Policy{Succeeded: dueAge}, SweepGrace: time.Hour})
			t.Logf("%s sweep: %s", kind, budget)
			for phase, prefixes := range want {
				if got := budget.Phases[phase].Prefixes; !maps.Equal(got, prefixes) {
					t.Errorf("%s %s lists %v, want %v", kind, phase, got, prefixes)
				}
			}
		})
	}
}

// TestPruneRequestBudget_CanceledRunKeepsCounts cancels a dry run partway and
// reads the counts it reached: the store calls by phase and the runs
// examined, due, and completed.
func TestPruneRequestBudget_CanceledRunKeepsCounts(t *testing.T) {
	t.Parallel()
	const total, after = 8, 40
	f := newFixture(t)
	writeEligibleFixture(f, total, 4)
	report, budget, err := measurePrune(t.Context(), f.store, Options{Policy: Policy{Succeeded: dueAge}, DryRun: true, Now: now}, after)
	t.Logf("canceled after %d calls: err=%v examined=%d due=%d completed=%d %s",
		after, err, report.RunsScanned, report.RunsScanned-report.NotDue, report.RunsPruned, budget)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Prune = %v, want context.Canceled", err)
	}
	// The meter cancels at its 40th call; the prune stops at the next call
	// that observes the context, which on this fixture is during the third
	// due run, after two completed.
	if examined, due, completed := report.RunsScanned, report.RunsScanned-report.NotDue, report.RunsPruned; examined != 3 || due != 3 || completed != 2 {
		t.Errorf("examined %d, due %d, completed %d; want 3, 3, 2", examined, due, completed)
	}
	if n := budget.mutations(); n != 0 {
		t.Errorf("canceled dry run issued %d mutating calls", n)
	}
	var calls int64
	for _, s := range budget.Phases {
		for _, n := range s.Calls {
			calls += n
		}
	}
	if calls < after {
		t.Errorf("counted %d calls, want at least %d", calls, after)
	}
}

// BenchmarkPruneDryRun dry-runs a whole-policy prune of a dataset of 200 runs,
// 20 of them due, in each form, and reports each phase's calls and listed keys.
func BenchmarkPruneDryRun(b *testing.B) {
	for _, kind := range budgetKinds {
		b.Run(string(kind), func(b *testing.B) {
			f := newFixture(b)
			writeEligibleFixture(f, 200, 20)
			f.toKind(kind)
			opts := Options{Policy: Policy{Succeeded: dueAge}, DryRun: true, Now: now}
			var last pruneBudget
			for b.Loop() {
				_, budget, err := measurePrune(b.Context(), f.store, opts, 0)
				if err != nil {
					b.Fatal(err)
				}
				last = budget
			}
			for _, name := range phaseOrder {
				s, ok := last.Phases[name]
				if !ok {
					continue
				}
				var calls int64
				for _, n := range s.Calls {
					calls += n
				}
				b.ReportMetric(float64(calls), name+"-calls")
				b.ReportMetric(float64(s.ListedKeys), name+"-keys")
			}
		})
	}
}
