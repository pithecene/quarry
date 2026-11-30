package lode

import (
	"context"
	"errors"
	"io"
	"iter"
	"maps"
	"slices"
	"strings"

	"github.com/pithecene/lode/lode"

	"github.com/pithecene/quarry/iox"
)

// listPrefetch bounds the manifests that an unfiltered listing loads ahead,
// concurrently. On a development bucket of 14,834 snapshots, loading them one
// at a time took 43 minutes, and 128 ahead took 67 seconds, in the same order
// with the same results.
const listPrefetch = 128

// manifestLister is a dataset's manifest listing, which views and writers have.
type manifestLister interface {
	Manifests(ctx context.Context, partition lode.PartitionPath, opts lode.ManifestListOptions) iter.Seq2[lode.LoadedManifest, error]
}

// RunSnapshots returns every committed snapshot that holds an object under
// prefix, in snapshot ID order. When prefix names a partition path and the
// dataset's partition index is complete, it lists only that partition with
// RequireComplete; when Lode reports ErrIndexIncomplete (an unmigrated
// dataset), it falls back to Lode's unfiltered manifest listing
// (CONTRACT_LODE.md §Run Contents). A dataset without snapshots holds none.
func RunSnapshots(ctx context.Context, ds manifestLister, prefix string) ([]*lode.Snapshot, error) {
	if part, ok := parseRunPartition(prefix); ok {
		snapshots, complete, err := indexedRunSnapshots(ctx, ds, part, prefix)
		if err != nil || complete {
			return snapshots, err
		}
	}
	var out []*lode.Snapshot
	for loaded, err := range ds.Manifests(ctx, lode.PartitionPath{}, lode.ManifestListOptions{Prefetch: listPrefetch}) {
		if errors.Is(err, lode.ErrNotFound) {
			break
		}
		if err != nil {
			return nil, WrapReadError(err, prefix)
		}
		if prefix == "" || holdsPrefix(loaded.Manifest, prefix) {
			out = append(out, &lode.Snapshot{ID: loaded.Ref.ID, Manifest: loaded.Manifest})
		}
	}
	return out, nil
}

func parseRunPartition(prefix string) (lode.PartitionPath, bool) {
	trimmed, ok := strings.CutSuffix(prefix, "/")
	if !ok || trimmed == "" {
		return lode.PartitionPath{}, false
	}
	part, err := lode.ParsePartitionPath(trimmed)
	return part, err == nil
}

func indexedRunSnapshots(ctx context.Context, ds manifestLister, part lode.PartitionPath, prefix string) ([]*lode.Snapshot, bool, error) {
	var out []*lode.Snapshot
	seen := map[lode.SnapshotID]bool{}
	for loaded, err := range ds.Manifests(ctx, part, lode.ManifestListOptions{Prefetch: listPrefetch, RequireComplete: true}) {
		if errors.Is(err, lode.ErrIndexIncomplete) {
			return nil, false, nil
		}
		if errors.Is(err, lode.ErrNotFound) {
			return nil, true, nil
		}
		if err != nil {
			return nil, false, WrapReadError(err, prefix)
		}
		if seen[loaded.Ref.ID] || !holdsPrefix(loaded.Manifest, prefix) {
			continue
		}
		seen[loaded.Ref.ID] = true
		out = append(out, &lode.Snapshot{ID: loaded.Ref.ID, Manifest: loaded.Manifest})
	}
	slices.SortFunc(out, func(a, b *lode.Snapshot) int { return strings.Compare(string(a.ID), string(b.ID)) })
	return out, true, nil
}

// ReadSnapshotRecords returns the records that the snapshots store under
// prefix, each data file read once.
func ReadSnapshotRecords(ctx context.Context, ds *lode.RecordView[lode.D], snapshots []*lode.Snapshot, prefix string) ([]lode.D, error) {
	seen := map[string]bool{}
	var out []lode.D
	for _, snap := range snapshots {
		recs, err := readManifestRecords(ctx, ds, snap.Manifest, prefix, seen)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	return out, nil
}

func holdsPrefix(m *lode.Manifest, prefix string) bool {
	return slices.ContainsFunc(m.Objects, func(obj lode.ObjectRef) bool { return underPrefix(obj.Path, prefix) })
}

// underPrefix reports whether an object lies in the partition tree under
// prefix, which ends with "/". An encoded partition value holds no "/", so
// the prefix matches whole segments.
func underPrefix(path, prefix string) bool {
	return strings.Contains(path, "/partitions/"+prefix)
}

// snapshotLoader is a dataset's manifest listing and its load of one
// snapshot by ID, which views and writers have.
type snapshotLoader interface {
	manifestLister
	Snapshot(ctx context.Context, id lode.SnapshotID) (*lode.Snapshot, error)
}

// Inventory answers a prune's reads of each run's snapshots without loading
// every manifest for each run. The first read takes Lode's unfiltered
// listing, which loads and validates each manifest once. Each later read
// checks Lode's removal fence, lists the keys of the canonical manifests and
// of the run's partition manifests, and adds only the snapshots that the
// inventory does not hold, so it finds each snapshot that committed since,
// a legacy one with partition manifests alone included, as a new unfiltered
// listing would, within the mixed-run limit that partitionOnly states
// (CONTRACT_LODE.md §Order of Operations). A held snapshot of
// the run whose canonical manifest is no longer listed is a legacy snapshot
// that only partition manifests record when no tombstone exists, and
// otherwise Lode reads it by ID. An Inventory is not safe for concurrent use.
type Inventory struct {
	dataset string
	store   lode.Store
	ds      snapshotLoader
	// held is each committed snapshot read so far, nil before the first read.
	held map[lode.SnapshotID]*lode.Manifest
	// gone is each ID that a run's partition copy named and Lode skipped as
	// expired or gone, which neither state reverses.
	gone map[lode.SnapshotID]bool
}

// NewInventory returns an empty inventory of dataset, whose handle ds
// reads through store.
func NewInventory(dataset string, store lode.Store, ds snapshotLoader) *Inventory {
	return &Inventory{dataset: dataset, store: store, ds: ds}
}

// RunSnapshots returns every committed snapshot that holds an object under
// prefix. Unlike the package's RunSnapshots, which keeps Lode's listing order,
// it returns them in snapshot ID order, so its result does not depend on
// which read first found each snapshot.
func (inv *Inventory) RunSnapshots(ctx context.Context, prefix string) ([]*lode.Snapshot, error) {
	if inv.held == nil {
		if part, ok := parseRunPartition(prefix); ok {
			snapshots, complete, err := indexedRunSnapshots(ctx, inv.ds, part, prefix)
			if err != nil || complete {
				return snapshots, err
			}
		}
		return inv.first(ctx, prefix)
	}
	listed, err := inv.refresh(ctx)
	if err != nil {
		return nil, err
	}
	if err := inv.partitionOnly(ctx, prefix, listed); err != nil {
		return nil, err
	}
	var out []*lode.Snapshot
	for id, m := range inv.held {
		if !holdsPrefix(m, prefix) {
			continue
		}
		if !listed[id] {
			live, err := inv.unlisted(ctx, id)
			if err != nil {
				return nil, WrapReadError(err, prefix)
			}
			if !live {
				delete(inv.held, id)
				continue
			}
		}
		out = append(out, &lode.Snapshot{ID: id, Manifest: m})
	}
	slices.SortFunc(out, func(a, b *lode.Snapshot) int { return strings.Compare(string(a.ID), string(b.ID)) })
	return out, nil
}

// partitionOnly holds each snapshot that a partition manifest under the
// run's prefix records and that neither the inventory nor the canonical
// listing holds. A writer before canonical manifests commits a snapshot with
// partition manifests alone (Lode CONTRACT_CORE §Head Pointer), so a refresh
// of canonical keys cannot find one committed after the first read. The
// ingestion engine writes one run per snapshot (IngestionEngine.validateEnvelope),
// so a partition manifest of such a snapshot lies under the run's prefix. A
// legacy snapshot that mixes runs, which only a writer outside the engine can
// produce, cannot be discovered by this run's read when it is new and has no
// copy under this run's prefix
// (CONTRACT_LODE.md §Run Contents). Each candidate is read through Lode's
// partition listing, which validates its manifest and leaves out an expired
// snapshot, so no lookup scans the dataset and no held copy is loaded.
func (inv *Inventory) partitionOnly(ctx context.Context, prefix string, listed map[lode.SnapshotID]bool) error {
	dir := inv.dir() + "partitions/" + prefix
	keys, err := inv.store.List(ctx, dir)
	if err != nil {
		return WrapReadError(err, dir)
	}
	// ids holds every ID listed in each partition, so a candidate's predecessor
	// positions the read; copies holds each candidate's partitions.
	ids := map[string][]lode.SnapshotID{}
	copies := map[lode.SnapshotID][]string{}
	for _, key := range keys {
		partition, id, ok := partitionManifest(strings.TrimPrefix(key, dir))
		if !ok {
			continue
		}
		p := prefix + partition
		ids[p] = append(ids[p], id)
		if _, held := inv.held[id]; held || listed[id] || inv.gone[id] {
			continue
		}
		copies[id] = append(copies[id], p)
	}
	// A candidate takes its copy in the smallest partition that still yields
	// it, as Lode's unfiltered listing does. One that no copy yields is expired
	// or gone, and neither state reverses.
	for _, id := range slices.Sorted(maps.Keys(copies)) {
		slices.Sort(copies[id])
		found := false
		for _, p := range copies[id] {
			m, ok, err := inv.loadCopy(ctx, p, id, ids[p])
			if err != nil {
				return err
			}
			if ok {
				inv.held[id] = m
				found = true
				break
			}
		}
		if !found {
			inv.gone[id] = true
		}
	}
	return nil
}

// loadCopy reads candidate id from its partition through Lode's partition
// listing, which lists in snapshot ID order. It starts after the
// candidate's predecessor among the partition's listed IDs, so it loads no
// copy that the inventory holds, and stops at the first ID past the
// candidate. A snapshot that committed in between with a lower ID is passed
// on the way, as an unfiltered listing would load it, and cannot hide the
// candidate (Lode CONTRACT_READ_API §Cursors vs Commit Order). It is false
// when Lode skips the candidate as expired or gone.
func (inv *Inventory) loadCopy(ctx context.Context, partition string, id lode.SnapshotID, listed []lode.SnapshotID) (*lode.Manifest, bool, error) {
	path, err := lode.ParsePartitionPath(partition)
	if err != nil {
		return nil, false, WrapReadError(err, partition)
	}
	var opts lode.ManifestListOptions
	slices.Sort(listed)
	if i, _ := slices.BinarySearch(listed, id); i > 0 {
		opts.StartAfter = lode.ManifestRef{ID: listed[i-1], Partition: path}
	}
	for loaded, err := range inv.ds.Manifests(ctx, path, opts) {
		if errors.Is(err, lode.ErrNotFound) {
			break
		}
		if err != nil {
			return nil, false, WrapReadError(err, partition)
		}
		switch {
		case loaded.Ref.ID == id:
			return loaded.Manifest, true, nil
		case loaded.Ref.ID > id:
			return nil, false, nil
		}
	}
	return nil, false, nil
}

// partitionManifest parses a key below the run's partition prefix of the form
// <partition>/segments/<snapshot>/manifest.json into its partition and ID.
func partitionManifest(rel string) (partition string, id lode.SnapshotID, ok bool) {
	rest, ok := strings.CutSuffix(rel, "/manifest.json")
	if !ok {
		return "", "", false
	}
	i := strings.LastIndex(rest, "/segments/")
	if i <= 0 {
		return "", "", false
	}
	idPart := rest[i+len("/segments/"):]
	if idPart == "" || strings.Contains(idPart, "/") {
		return "", "", false
	}
	return rest[:i], lode.SnapshotID(idPart), true
}

// unlisted reports whether a held snapshot whose canonical manifest is no
// longer listed is still live. Without a tombstone it is a legacy snapshot
// that its partition manifests record, since expiry records the tombstone
// before it deletes a manifest. With one, Lode reads the tombstone, which
// tells an expiry from a placeholder and fails on a malformed one.
func (inv *Inventory) unlisted(ctx context.Context, id lode.SnapshotID) (bool, error) {
	tombstoned, err := inv.store.Exists(ctx, inv.dir()+"expired/"+string(id))
	if err != nil || !tombstoned {
		return !tombstoned, err
	}
	_, err = inv.ds.Snapshot(ctx, id)
	if errors.Is(err, lode.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// first fills the inventory from Lode's unfiltered listing.
func (inv *Inventory) first(ctx context.Context, prefix string) ([]*lode.Snapshot, error) {
	all, err := RunSnapshots(ctx, inv.ds, "")
	if err != nil {
		return nil, err
	}
	inv.held = make(map[lode.SnapshotID]*lode.Manifest, len(all))
	inv.gone = map[lode.SnapshotID]bool{}
	for _, s := range all {
		inv.held[s.ID] = s.Manifest
	}
	var out []*lode.Snapshot
	for _, id := range slices.Sorted(maps.Keys(inv.held)) {
		if m := inv.held[id]; holdsPrefix(m, prefix) {
			out = append(out, &lode.Snapshot{ID: id, Manifest: m})
		}
	}
	return out, nil
}

// dir is the dataset's directory in the store.
func (inv *Inventory) dir() string { return "datasets/" + inv.dataset + "/" }

// refresh checks the removal fence, lists the canonical manifest keys, and
// loads each listed snapshot that the inventory does not hold. It returns
// the listed snapshot IDs. A listed snapshot that Lode reports absent, as one
// whose expiry deleted its manifest after the listing, is not held.
func (inv *Inventory) refresh(ctx context.Context) (map[lode.SnapshotID]bool, error) {
	if err := inv.checkLive(ctx); err != nil {
		return nil, err
	}
	// Quarry's Hive layout keeps each canonical manifest at
	// datasets/<dataset>/segments/<snapshot>/manifest.json.
	dir := inv.dir() + "segments/"
	keys, err := inv.store.List(ctx, dir)
	if err != nil {
		return nil, WrapReadError(err, dir)
	}
	listed := make(map[lode.SnapshotID]bool, len(inv.held))
	var unheld []lode.SnapshotID
	for _, key := range keys {
		id, ok := strings.CutSuffix(strings.TrimPrefix(key, dir), "/manifest.json")
		if !ok || id == "" || strings.Contains(id, "/") {
			continue
		}
		listed[lode.SnapshotID(id)] = true
		if _, held := inv.held[lode.SnapshotID(id)]; !held {
			unheld = append(unheld, lode.SnapshotID(id))
		}
	}
	slices.Sort(unheld)
	for _, id := range unheld {
		snap, err := inv.ds.Snapshot(ctx, id)
		if errors.Is(err, lode.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, WrapReadError(err, dir)
		}
		inv.held[id] = snap.Manifest
	}
	return listed, nil
}

// removedPointer is the value of the head pointer that Lode's removal of a
// dataset leaves (Lode PUBLIC_API.md §Root.RemoveDataset).
const removedPointer = "lode:removed"

// checkLive returns lode.ErrRemoved when the dataset's head pointer holds
// Lode's removal fence, as each Lode read checks before it lists. A missing
// pointer is live: a dataset can hold snapshots from before pointers.
func (inv *Inventory) checkLive(ctx context.Context) error {
	path := inv.dir() + "latest"
	rc, err := inv.store.Get(ctx, path)
	if errors.Is(err, lode.ErrNotFound) {
		return nil
	}
	if err != nil {
		return WrapReadError(err, path)
	}
	defer iox.DiscardClose(rc)
	body, err := io.ReadAll(rc)
	if err != nil {
		return WrapReadError(err, path)
	}
	if strings.TrimSpace(string(body)) == removedPointer {
		return WrapReadError(lode.ErrRemoved, path)
	}
	return nil
}
