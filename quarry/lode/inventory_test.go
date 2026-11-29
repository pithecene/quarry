package lode_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pithecene/lode/lode"

	"github.com/pithecene/quarry/iox"
	qlode "github.com/pithecene/quarry/lode"
)

// A later read of an inventory loads only the snapshots that committed since
// its last read, unindexed ones included, and drops the expired ones.
func TestInventory_ExtendsRatherThanRepeats(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := &getCountingStore{RangeStore: lode.NewMemory(), gets: map[string]int{}}
	ds, write := openRun1(t, "quarry", store)
	const prefix = "source=src/category=cat/day=" + artifactTestDay + "/run_id=r1/"
	first, second := write(1), write(2)
	inv := qlode.NewInventory("quarry", store, ds)
	read := func() []lode.SnapshotID {
		t.Helper()
		snaps, err := inv.RunSnapshots(ctx, prefix)
		if err != nil {
			t.Fatal(err)
		}
		ids := make([]lode.SnapshotID, len(snaps))
		for i, s := range snaps {
			ids[i] = s.ID
		}
		return ids
	}
	if got, want := read(), slices.Sorted(slices.Values([]lode.SnapshotID{first, second})); !slices.Equal(got, want) {
		t.Fatalf("first read = %v, want %v", got, want)
	}

	// A snapshot that commits without its partition index is found, and only
	// its manifest is loaded.
	third := write(3)
	keys, err := store.List(ctx, "datasets/quarry/partitions/")
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if strings.Contains(k, "/segments/"+string(third)+"/") {
			if err := store.Delete(ctx, k); err != nil {
				t.Fatal(err)
			}
		}
	}
	store.mu.Lock()
	clear(store.gets)
	store.mu.Unlock()
	if got, want := read(), slices.Sorted(slices.Values([]lode.SnapshotID{first, second, third})); !slices.Equal(got, want) {
		t.Fatalf("second read = %v, want %v with the unindexed %s", got, want, third)
	}
	for key := range store.gets {
		if strings.HasSuffix(key, "/manifest.json") && !strings.Contains(key, string(third)) {
			t.Errorf("second read loaded the held manifest %s", key)
		}
	}

	// An expired snapshot drops out.
	if _, err := ds.Expire(ctx, lode.ExpireRequest{IDs: []lode.SnapshotID{first}}); err != nil {
		t.Fatal(err)
	}
	if got, want := read(), slices.Sorted(slices.Values([]lode.SnapshotID{second, third})); !slices.Equal(got, want) {
		t.Fatalf("read after the expiry = %v, want %v", got, want)
	}
}

// inventoryFixture writes snapshots of run r1 and returns a read of the
// run's snapshot IDs through one inventory.
func inventoryFixture(t *testing.T, store lode.RangeStore, n int) (*lode.Records[lode.D], []lode.SnapshotID, func() ([]lode.SnapshotID, error)) {
	t.Helper()
	ctx := t.Context()
	ds, err := qlode.OpenDataset(ctx, "quarry", store)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]lode.SnapshotID, n)
	for i := range n {
		rec := lode.D{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r1", "event_type": "item", "seq": i}
		snap, err := ds.Write(ctx, []lode.D{rec}, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = snap.ID
	}
	inv := qlode.NewInventory("quarry", store, ds)
	read := func() ([]lode.SnapshotID, error) {
		snaps, err := inv.RunSnapshots(ctx, "source=src/category=cat/day="+artifactTestDay+"/run_id=r1/")
		var got []lode.SnapshotID
		for _, s := range snaps {
			got = append(got, s.ID)
		}
		return got, err
	}
	makeUnmigratedLegacyDataset(ctx, t, store, "quarry")
	return ds, ids, read
}

// A held snapshot whose canonical manifest is gone without a tombstone is a
// legacy snapshot that its partition manifests record, so it stays; once
// expiry records its tombstone, it drops out.
func TestInventory_KeepsAPartitionOnlySnapshotUntilItExpires(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := &listCountingStore{RangeStore: lode.NewMemory()}
	ds, ids, read := inventoryFixture(t, store, 3)
	want := slices.Sorted(slices.Values(ids))
	if got, err := read(); err != nil || !slices.Equal(got, want) {
		t.Fatalf("first read = %v, %v; want %v", got, err, want)
	}
	if err := store.Delete(ctx, "datasets/quarry/segments/"+string(ids[0])+"/manifest.json"); err != nil {
		t.Fatal(err)
	}
	store.reset()
	if got, err := read(); err != nil || !slices.Equal(got, want) {
		t.Fatalf("read without the canonical manifest = %v, %v; want %v", got, err, want)
	}
	// The legacy snapshot is kept without Lode's scan of the dataset.
	if wide := store.wide(); len(wide) != 0 {
		t.Fatalf("read listed %v, want only the canonical manifests and the run's partitions", wide)
	}
	if _, err := ds.Expire(ctx, lode.ExpireRequest{IDs: []lode.SnapshotID{ids[0]}}); err != nil {
		t.Fatal(err)
	}
	want = slices.Sorted(slices.Values(ids[1:]))
	if got, err := read(); err != nil || !slices.Equal(got, want) {
		t.Fatalf("read after the expiry = %v, %v; want %v", got, err, want)
	}
}

// A held snapshot without its canonical manifest whose tombstone key exists is
// read through Lode: an empty placeholder keeps the live snapshot, and a
// malformed tombstone fails the read rather than dropping it.
func TestInventory_ReadsATombstoneThroughLode(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, tombstone string
		fails           bool
	}{
		{"an empty placeholder keeps the snapshot", "", false},
		{"a malformed tombstone fails the read", "{", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store := lode.NewMemory()
			_, ids, read := inventoryFixture(t, store, 2)
			if _, err := read(); err != nil {
				t.Fatal(err)
			}
			if err := store.Delete(ctx, "datasets/quarry/segments/"+string(ids[0])+"/manifest.json"); err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, "datasets/quarry/expired/"+string(ids[0]), strings.NewReader(tc.tombstone)); err != nil {
				t.Fatal(err)
			}
			got, err := read()
			if tc.fails {
				if err == nil {
					t.Fatalf("read = %v; want the malformed tombstone's error", got)
				}
				return
			}
			if want := slices.Sorted(slices.Values(ids)); err != nil || !slices.Equal(got, want) {
				t.Fatalf("read = %v, %v; want %v", got, err, want)
			}
		})
	}
}

// listCountingStore records the prefixes that List reads.
type listCountingStore struct {
	lode.RangeStore
	mu    sync.Mutex
	lists []string
}

func (s *listCountingStore) List(ctx context.Context, prefix string) ([]string, error) {
	s.mu.Lock()
	s.lists = append(s.lists, prefix)
	s.mu.Unlock()
	return s.RangeStore.List(ctx, prefix)
}

func (s *listCountingStore) reset() {
	s.mu.Lock()
	s.lists = nil
	s.mu.Unlock()
}

// wide returns the listings other than the canonical manifest directory, the
// tombstones that Lode's partition listing filters by, and those under the
// read run's own partition prefix: a listing of the dataset.
func (s *listCountingStore) wide() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	run := "datasets/quarry/partitions/source=src/category=cat/day=" + artifactTestDay + "/run_id=r1/"
	for _, p := range s.lists {
		if p != "datasets/quarry/segments/" && p != "datasets/quarry/expired/" && !strings.HasPrefix(p, run) {
			out = append(out, p)
		}
	}
	return out
}

// A later read checks Lode's removal fence, as each Lode listing does, even
// when nothing committed since the last read.
func TestInventory_ReportsARemovedDataset(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := lode.NewMemory()
	_, _, read := inventoryFixture(t, store, 1)
	if _, err := read(); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, "datasets/quarry/latest"); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, "datasets/quarry/latest", strings.NewReader("lode:removed")); err != nil {
		t.Fatal(err)
	}
	if got, err := read(); !errors.Is(err, lode.ErrRemoved) {
		t.Fatalf("read after the removal fence = %v, %v; want lode.ErrRemoved", got, err)
	}
}

// Snapshots that commit with partition manifests alone after the first read,
// as a writer before canonical manifests commits them, are found by the next
// read of their run without a listing of the dataset, and a partition copy
// that an interrupted expiry left of a snapshot never held is left out.
func TestInventory_FindsPartitionOnlyCommits(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		late    int
		expired bool
	}{
		{"one late commit", 1, false},
		{"two late commits", 2, false},
		{"a residual copy of an expired snapshot", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			gets := &getCountingStore{RangeStore: lode.NewMemory(), gets: map[string]int{}}
			store := &listCountingStore{RangeStore: gets}
			ds, ids, read := inventoryFixture(t, store, 1)
			if got, err := read(); err != nil || len(got) != 1 {
				t.Fatalf("first read = %v, %v; want one snapshot", got, err)
			}
			want := slices.Clone(ids)
			for i := range tc.late {
				rec := lode.D{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r1", "event_type": "item", "seq": 10 + i}
				late, err := ds.Write(ctx, []lode.D{rec}, nil)
				if err != nil {
					t.Fatal(err)
				}
				makeUnmigratedLegacyDataset(ctx, t, store, "quarry")
				if tc.expired {
					residual(t, store, ds, late.ID)
					makeUnmigratedLegacyDataset(ctx, t, store, "quarry")
					continue
				}
				if err := store.Delete(ctx, "datasets/quarry/segments/"+string(late.ID)+"/manifest.json"); err != nil {
					t.Fatal(err)
				}
				want = append(want, late.ID)
			}
			store.reset()
			gets.mu.Lock()
			clear(gets.gets)
			gets.mu.Unlock()
			if got, err := read(); err != nil || !slices.Equal(got, slices.Sorted(slices.Values(want))) {
				t.Fatalf("read after the late commits = %v, %v; want %v", got, err, slices.Sorted(slices.Values(want)))
			}
			if wide := store.wide(); len(wide) != 0 {
				t.Fatalf("read listed %v, want no listing of the dataset", wide)
			}
			for key := range gets.gets {
				if strings.HasSuffix(key, "/manifest.json") && strings.Contains(key, string(ids[0])) {
					t.Errorf("read loaded the held manifest %s", key)
				}
			}
		})
	}
}

// residual expires a snapshot and puts back one of its partition copies, as
// an expiry that stopped after its tombstone and canonical manifest leaves it.
func residual(t *testing.T, store lode.RangeStore, ds *lode.Records[lode.D], id lode.SnapshotID) {
	t.Helper()
	ctx := t.Context()
	// Another run takes the head, which expiry never removes.
	other := lode.D{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r2", "event_type": "item", "seq": 0}
	if _, err := ds.Write(ctx, []lode.D{other}, nil); err != nil {
		t.Fatal(err)
	}
	keys, err := store.List(ctx, "datasets/quarry/partitions/")
	if err != nil {
		t.Fatal(err)
	}
	var copyKey string
	var body []byte
	for _, k := range keys {
		if strings.Contains(k, "/segments/"+string(id)+"/manifest.json") {
			var err error
			if body, err = readAll(ctx, store, k); err != nil {
				t.Fatal(err)
			}
			copyKey = k
		}
	}
	if copyKey == "" {
		t.Fatal("no partition copy to leave behind")
	}
	if report, err := ds.Expire(ctx, lode.ExpireRequest{IDs: []lode.SnapshotID{id}}); err != nil || len(report.Expired) != 1 {
		t.Fatalf("Expire = %+v, %v; want %s expired", report, err, id)
	}
	if left, err := store.Exists(ctx, copyKey); err != nil {
		t.Fatal(err)
	} else if !left {
		if err := store.Put(ctx, copyKey, bytes.NewReader(body)); err != nil {
			t.Fatal(err)
		}
	}
}

// readAll reads one object and closes it on every path.
func readAll(ctx context.Context, store lode.RangeStore, key string) ([]byte, error) {
	rc, err := store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer iox.DiscardClose(rc)
	return io.ReadAll(rc)
}

// A dataset named "segments" finds a late partition-only commit like any
// other: the key parse cannot mistake the dataset's name for the snapshot
// directory.
func TestInventory_FindsAPartitionOnlyCommitInADatasetNamedSegments(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := lode.NewMemory()
	ds, write := openRun1(t, "segments", store)
	first := write(1)
	inv := qlode.NewInventory("segments", store, ds)
	prefix := "source=src/category=cat/day=" + artifactTestDay + "/run_id=r1/"
	if _, err := inv.RunSnapshots(ctx, prefix); err != nil {
		t.Fatal(err)
	}
	late := write(2)
	if err := store.Delete(ctx, "datasets/segments/segments/"+string(late)+"/manifest.json"); err != nil {
		t.Fatal(err)
	}
	snaps, err := inv.RunSnapshots(ctx, prefix)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]lode.SnapshotID, len(snaps))
	for i, s := range snaps {
		got[i] = s.ID
	}
	if want := slices.Sorted(slices.Values([]lode.SnapshotID{first, late})); !slices.Equal(got, want) {
		t.Fatalf("read = %v, want %v", got, want)
	}
}

// openRun1 opens dataset over store and returns it with a write of one record
// of run r1, which converts commits into unmigrated 1.2.0 format so legacy
// Inventory fallback tests exercise pre-migration datasets.
func openRun1(t *testing.T, dataset string, store lode.RangeStore) (*lode.Records[lode.D], func(seq int) lode.SnapshotID) {
	t.Helper()
	ds, err := qlode.OpenDataset(t.Context(), dataset, store)
	if err != nil {
		t.Fatal(err)
	}
	return ds, func(seq int) lode.SnapshotID {
		t.Helper()
		rec := lode.D{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r1", "event_type": "item", "seq": seq}
		snap, err := ds.Write(t.Context(), []lode.D{rec}, nil)
		if err != nil {
			t.Fatal(err)
		}
		makeUnmigratedLegacyDataset(t.Context(), t, store, dataset)
		return snap.ID
	}
}

func makeUnmigratedLegacyDataset(ctx context.Context, t *testing.T, store lode.RangeStore, dataset string) {
	t.Helper()
	if err := store.Delete(ctx, "datasets/"+dataset+"/index-complete.json"); err != nil && !errors.Is(err, lode.ErrNotFound) {
		t.Fatal(err)
	}
	keys, err := store.List(ctx, "datasets/"+dataset+"/")
	if err != nil {
		t.Fatal(err)
	}
	downgrade := strings.NewReplacer(
		`"format_version":"1.3.0"`, `"format_version":"1.2.0"`,
		`"format_version": "1.3.0"`, `"format_version": "1.2.0"`,
		`"publication_protocol":"index-first-v1",`, ``,
		`"publication_protocol": "index-first-v1",`, ``,
		`"partition_index":"complete",`, ``,
		`"partition_index": "complete",`, ``,
	)
	for _, k := range keys {
		if !strings.HasPrefix(k, "datasets/"+dataset+"/segments/") || !strings.HasSuffix(k, "/manifest.json") {
			continue
		}
		raw, rErr := readAll(ctx, store, k)
		if rErr != nil {
			t.Fatal(rErr)
		}
		v12 := downgrade.Replace(string(raw))
		if v12 != string(raw) {
			if err := store.Delete(ctx, k); err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, k, strings.NewReader(v12)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, k := range keys {
		rest, ok := strings.CutSuffix(k, "/reference")
		if !ok || !strings.HasPrefix(k, "datasets/"+dataset+"/partitions/") {
			continue
		}
		idx := strings.LastIndex(rest, "/segments/")
		if idx < 0 {
			continue
		}
		id := rest[idx+len("/segments/"):]
		canonKey := "datasets/" + dataset + "/segments/" + id + "/manifest.json"
		raw, rErr := readAll(ctx, store, canonKey)
		if rErr != nil {
			if errors.Is(rErr, lode.ErrNotFound) {
				continue
			}
			t.Fatal(rErr)
		}
		copyKey := rest + "/manifest.json"
		if exists, _ := store.Exists(ctx, copyKey); !exists {
			if err := store.Put(ctx, copyKey, bytes.NewReader(raw)); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Delete(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
}

// interleaveStore runs inject once, just before the first listing whose
// prefix ends with suffix returns.
type interleaveStore struct {
	lode.RangeStore
	suffix string
	inject func()
	done   bool
}

func (s *interleaveStore) List(ctx context.Context, prefix string) ([]string, error) {
	if !s.done && strings.HasSuffix(prefix, s.suffix) {
		s.done = true
		s.inject()
	}
	return s.RangeStore.List(ctx, prefix)
}

// A snapshot whose ID sorts between a held snapshot and a late
// partition-only candidate can commit after the read lists the run and
// before it lists the candidate's partition, since an ID dates the start of
// a write. The candidate, which committed before the read, is still found,
// and the next read keeps it.
func TestInventory_FindsACandidatePastALaterCommitWithALowerID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	mem := lode.NewMemory()
	store := &interleaveStore{RangeStore: mem, suffix: "/event_type=item/segments/"}
	ds, write := openRun1(t, "quarry", store)
	first := write(1)
	inv := qlode.NewInventory("quarry", store, ds)
	prefix := "source=src/category=cat/day=" + artifactTestDay + "/run_id=r1/"
	if _, err := inv.RunSnapshots(ctx, prefix); err != nil {
		t.Fatal(err)
	}
	// A pause keeps the two IDs at least one tick apart, so one fits between.
	time.Sleep(time.Millisecond)
	late := write(2)
	if err := mem.Delete(ctx, "datasets/quarry/segments/"+string(late)+"/manifest.json"); err != nil {
		t.Fatal(err)
	}
	// The slower writer's snapshot takes an ID between the two.
	ns, _, _ := strings.Cut(string(late), "-")
	n, err := strconv.ParseInt(ns, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	between := lode.SnapshotID(strconv.FormatInt(n-1, 10) + "-0000000000000000")
	if between <= first || between >= late {
		t.Fatalf("no ID between %s and %s", first, late)
	}
	dir := "datasets/quarry/partitions/" + prefix + "event_type=item/segments/"
	store.inject = func() {
		body, err := readAll(ctx, mem, dir+string(late)+"/manifest.json")
		if err != nil {
			t.Error(err)
			return
		}
		other := strings.ReplaceAll(string(body), string(late), string(between))
		if err := mem.Put(ctx, dir+string(between)+"/manifest.json", strings.NewReader(other)); err != nil {
			t.Error(err)
		}
	}
	for range 2 {
		snaps, err := inv.RunSnapshots(ctx, prefix)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(snaps, func(s *lode.Snapshot) bool { return s.ID == late }) {
			t.Fatalf("read = %d snapshots without %s, which committed before the read", len(snaps), late)
		}
	}
	if !store.done {
		t.Fatal("the interleaved commit never happened")
	}
}

// A late partition-only snapshot takes its copy in the smallest partition that
// still yields it, as Lode's own listing does: a malformed later copy is not
// read, even beside another late snapshot in that later partition, and a
// first copy that goes before the read leaves the later one.
func TestInventory_ReadsAPartitionOnlySnapshotFromOneCopy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		firstGoes  bool
		secondLate bool
	}{
		{"a malformed later copy beside another late snapshot", false, true},
		{"a first copy that goes before the read", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			mem := lode.NewMemory()
			store := &interleaveStore{RangeStore: mem, suffix: "/event_type=item/segments/", inject: func() {}}
			ds, write := openRun1(t, "quarry", store)
			write(1)
			inv := qlode.NewInventory("quarry", store, ds)
			prefix := "source=src/category=cat/day=" + artifactTestDay + "/run_id=r1/"
			if _, err := inv.RunSnapshots(ctx, prefix); err != nil {
				t.Fatal(err)
			}
			store.done = false
			partitionOnly := func(recs ...lode.D) lode.SnapshotID {
				t.Helper()
				snap, err := ds.Write(ctx, recs, nil)
				if err != nil {
					t.Fatal(err)
				}
				makeUnmigratedLegacyDataset(ctx, t, mem, "quarry")
				if err := mem.Delete(ctx, "datasets/quarry/segments/"+string(snap.ID)+"/manifest.json"); err != nil {
					t.Fatal(err)
				}
				return snap.ID
			}
			rec := func(eventType string, seq int) lode.D {
				return lode.D{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r1", "event_type": eventType, "seq": seq}
			}
			late := partitionOnly(rec("item", 2), rec("run_complete", 3))
			want := []lode.SnapshotID{late}
			copyAt := func(eventType string) string {
				return "datasets/quarry/partitions/" + prefix + "event_type=" + eventType + "/segments/" + string(late) + "/manifest.json"
			}
			if tc.secondLate {
				if err := mem.Delete(ctx, copyAt("run_complete")); err != nil {
					t.Fatal(err)
				}
				if err := mem.Put(ctx, copyAt("run_complete"), strings.NewReader("{")); err != nil {
					t.Fatal(err)
				}
				want = append(want, partitionOnly(rec("run_complete", 4)))
			}
			if tc.firstGoes {
				store.inject = func() {
					if err := mem.Delete(ctx, copyAt("item")); err != nil {
						t.Error(err)
					}
				}
			}
			snaps, err := inv.RunSnapshots(ctx, prefix)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range want {
				if !slices.ContainsFunc(snaps, func(s *lode.Snapshot) bool { return s.ID == id }) {
					t.Errorf("read = %d snapshots without %s", len(snaps), id)
				}
			}
			if tc.firstGoes {
				if left, err := mem.Exists(ctx, copyAt("item")); err != nil || left {
					t.Errorf("first copy still present = %t, %v; want it gone, so the read fell back", left, err)
				}
			}
		})
	}
}

func TestInventory_IndexCompleteReadsOnlyRunPartition(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	gets := &getCountingStore{RangeStore: lode.NewMemory(), gets: map[string]int{}}
	store := &listCountingStore{RangeStore: gets}
	ds, err := qlode.OpenDataset(ctx, "quarry", store)
	if err != nil {
		t.Fatal(err)
	}
	var bgIDs []lode.SnapshotID
	for i := range 15 {
		rec := lode.D{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r-bg", "event_type": "item", "seq": i}
		snap, wErr := ds.Write(ctx, []lode.D{rec}, nil)
		if wErr != nil {
			t.Fatal(wErr)
		}
		bgIDs = append(bgIDs, snap.ID)
	}
	targetSnap, err := ds.Write(ctx, []lode.D{
		{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r1", "event_type": "item", "seq": 1},
		{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r1", "event_type": "run_complete", "seq": 2},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	store.reset()
	gets.mu.Lock()
	clear(gets.gets)
	gets.mu.Unlock()

	inv := qlode.NewInventory("quarry", store, ds)
	const prefix = "source=src/category=cat/day=" + artifactTestDay + "/run_id=r1/"
	snaps, err := inv.RunSnapshots(ctx, prefix)
	if err != nil || len(snaps) != 1 || snaps[0].ID != targetSnap.ID {
		t.Fatalf("RunSnapshots(index-complete) = %v, %v; want [%s]", snaps, err, targetSnap.ID)
	}
	store.mu.Lock()
	lists := slices.Clone(store.lists)
	store.mu.Unlock()
	if slices.Contains(lists, "datasets/quarry/segments/") {
		t.Fatalf("index-complete Inventory listed canonical segments/: %v", lists)
	}
	for _, bgID := range bgIDs {
		if gets.gets["datasets/quarry/segments/"+string(bgID)+"/manifest.json"] > 0 {
			t.Fatalf("index-complete Inventory loaded background manifest %s", bgID)
		}
	}
}
