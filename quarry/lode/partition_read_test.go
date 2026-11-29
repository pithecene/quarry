package lode_test

import (
	"context"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/pithecene/lode/lode"

	qlode "github.com/pithecene/quarry/lode"
)

// getCountingStore counts the Get requests for each key.
type getCountingStore struct {
	lode.RangeStore
	mu   sync.Mutex
	gets map[string]int
}

func (s *getCountingStore) Get(ctx context.Context, p string) (io.ReadCloser, error) {
	s.mu.Lock()
	s.gets[p]++
	s.mu.Unlock()
	return s.RangeStore.Get(ctx, p)
}

// A partition read loads each manifest once, and no key is read a second time.
func TestReadPartitionRecords_ReadsEachKeyOnce(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := &getCountingStore{RangeStore: lode.NewMemory(), gets: map[string]int{}}
	ds, err := qlode.OpenDataset(ctx, "quarry", store)
	if err != nil {
		t.Fatal(err)
	}
	const batches = 5
	for i := range batches {
		rec := lode.D{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r1", "event_type": "item", "seq": i}
		if _, err := ds.Write(ctx, []lode.D{rec}, nil); err != nil {
			t.Fatal(err)
		}
	}
	view, err := qlode.OpenView(ctx, "quarry", store)
	if err != nil {
		t.Fatal(err)
	}
	parts, err := view.ListPartitions(ctx, lode.PartitionListOptions{})
	if err != nil || len(parts) != 1 {
		t.Fatalf("partitions %v, %v; want one", parts, err)
	}
	store.mu.Lock()
	clear(store.gets)
	store.mu.Unlock()

	recs, err := qlode.ReadPartitionRecords(ctx, view, parts[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != batches {
		t.Fatalf("read %d records, want %d", len(recs), batches)
	}
	manifests := 0
	for key, n := range store.gets {
		if n > 1 {
			t.Errorf("Get %s: %d requests, want 1", key, n)
		}
		if strings.HasSuffix(key, "manifest.json") {
			manifests++
		}
	}
	if manifests != batches {
		t.Errorf("read %d manifests, want %d", manifests, batches)
	}
}

func TestReadPartitionRecords_SelectiveRetrievalAndEmptyPartition(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := &getCountingStore{RangeStore: lode.NewMemory(), gets: map[string]int{}}
	ds, err := qlode.OpenDataset(ctx, "quarry", store)
	if err != nil {
		t.Fatal(err)
	}
	for bg := range 20 {
		rec := lode.D{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r-bg", "event_type": "item", "seq": bg}
		if _, err := ds.Write(ctx, []lode.D{rec}, nil); err != nil {
			t.Fatal(err)
		}
	}
	for seq := range 2 {
		rec := lode.D{"source": "src", "category": "cat", "day": artifactTestDay, "run_id": "r-target", "event_type": "item", "seq": seq}
		if _, err := ds.Write(ctx, []lode.D{rec}, nil); err != nil {
			t.Fatal(err)
		}
	}
	view, err := qlode.OpenView(ctx, "quarry", store)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("reads only the requested partition manifests", func(t *testing.T) {
		store.mu.Lock()
		clear(store.gets)
		store.mu.Unlock()

		target, err := lode.ParsePartitionPath("source=src/category=cat/day=" + artifactTestDay + "/run_id=r-target/event_type=item")
		if err != nil {
			t.Fatal(err)
		}
		recs, err := qlode.ReadPartitionRecords(ctx, view, target)
		if err != nil || len(recs) != 2 {
			t.Fatalf("ReadPartitionRecords = %d records, %v; want 2", len(recs), err)
		}
		manifests := 0
		for key := range store.gets {
			if strings.HasSuffix(key, "/manifest.json") {
				manifests++
			}
		}
		if manifests != 2 {
			t.Fatalf("loaded %d manifests, want 2 (skipping all 20 background snapshots)", manifests)
		}
	})

	t.Run("empty partition returns nil without scanning dataset manifests", func(t *testing.T) {
		store.mu.Lock()
		clear(store.gets)
		store.mu.Unlock()

		empty, err := lode.ParsePartitionPath("source=src/category=cat/day=" + artifactTestDay + "/run_id=r-absent/event_type=item")
		if err != nil {
			t.Fatal(err)
		}
		recs, err := qlode.ReadPartitionRecords(ctx, view, empty)
		if err != nil || len(recs) != 0 {
			t.Fatalf("ReadPartitionRecords(empty) = %v, %v; want empty, nil", recs, err)
		}
		for key := range store.gets {
			if strings.HasSuffix(key, "/manifest.json") {
				t.Fatalf("empty partition read loaded manifest %s", key)
			}
		}
	})
}
