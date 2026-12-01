// Package migration executes a planned IPv4 pool split against a durable
// journal. It publishes a new generation by appending rewritten lease events
// followed by a single pool-migration watermark event, so a crash at any point
// leaves the destination absent (temp file only) and a rerun resumes from the
// same high-water mark instead of allocating an old-pool address twice.
package migration

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
)

// Input is one publish invocation. The destination must not already exist.
type Input struct {
	SourceJournal string
	DestJournal   string
	Plan          pools.SplitPlan
	// Now supplies the publish timestamp; the zero value uses wall clock.
	Now time.Time
	// Fault optionally tears the staged journal before its final sync, to
	// prove a crash never publishes a half-migrated generation.
	Fault journal.FaultPoint
}

// Report summarizes a completed publish.
type Report struct {
	SourceJournal  string                     `json:"source_journal"`
	DestJournal    string                     `json:"dest_journal"`
	FromGeneration uint64                     `json:"from_generation"`
	ToGeneration   uint64                     `json:"to_generation"`
	Replayed       int                        `json:"replayed_events"`
	Rewritten      int                        `json:"rewritten_leases"`
	Retained       int                        `json:"retained_leases"`
	Terminal       int                        `json:"terminal_leases"`
	Blocking       []pools.SplitItem          `json:"blocking,omitempty"`
	Bindings       []journal.MigrationBinding `json:"bindings"`
	Watermark      journal.MigrationRecord    `json:"watermark"`
}

// Publish reads the source journal, applies the split plan, and writes a new
// journal containing every original lease event (rewritten for the affected
// pool) followed by one migration watermark. The source journal is never
// modified. The destination is staged in a temp file and atomically renamed,
// so a crash cannot leave a half-published generation.
func Publish(in Input) (Report, error) {
	if in.SourceJournal == in.DestJournal {
		return Report{}, fmt.Errorf("migration: destination journal must differ from source")
	}
	if _, err := os.Stat(in.DestJournal); err == nil {
		return Report{}, fmt.Errorf("migration: destination %s already exists", in.DestJournal)
	}
	now := in.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}

	scan, err := journal.Scan(in.SourceJournal)
	if err != nil {
		return Report{}, fmt.Errorf("migration: scan source: %w", err)
	}
	// A source journal that already crossed this boundary cannot be migrated
	// again. The watermark pins the high-water mark and a reopen must not
	// re-allocate any old-pool address.
	for _, mark := range journal.MigrationsIn(scan.Events) {
		if mark.FromGeneration == in.Plan.OldGeneration && mark.SourcePool == in.Plan.OldPoolID {
			return Report{}, fmt.Errorf("migration: source already published split %s gen %d->%d; refusing to re-enter the old boundary", mark.SourcePool, mark.FromGeneration, mark.ToGeneration)
		}
	}

	// Replay into a store so the identity/resource indexes expose the
	// authoritative newest generation of every lease at the latest event.
	store := leases.NewStore()
	var latest time.Time
	for _, e := range scan.Events {
		if e.Kind != journal.LeaseApplied || e.Lease == nil {
			continue
		}
		if err := store.Apply(*e.Lease); err != nil {
			return Report{}, fmt.Errorf("migration: replay %d: %w", e.Sequence, err)
		}
		if e.At.After(latest) {
			latest = e.At
		}
	}
	if latest.IsZero() {
		latest = now
	}

	var live []pools.SplitBinding
	for _, l := range store.Occupying(latest) {
		if l.PoolID != in.Plan.OldPoolID {
			continue
		}
		live = append(live, pools.SplitBinding{LeaseID: l.ID, Identity: l.Identity, PoolID: l.PoolID, Resource: l.Resource})
	}
	sort.Slice(live, func(i, j int) bool { return live[i].LeaseID < live[j].LeaseID })

	result, err := pools.PlanSplit(in.Plan, live)
	if err != nil {
		return Report{}, err
	}
	if result.Blocking != 0 {
		var blocking []pools.SplitItem
		for _, item := range result.Items {
			if item.Action == pools.Reject {
				blocking = append(blocking, item)
			}
		}
		return Report{Blocking: blocking}, fmt.Errorf("migration: %d binding(s) cannot map into the new boundary; publish blocked", len(blocking))
	}
	if err := pools.AssertSplitOwnership(result.Items); err != nil {
		return Report{}, err
	}

	// Stage into a unique temp file beside the destination. A crash before
	// the atomic rename leaves only an ignored temp file; the destination
	// never appears, so the operator can rerun Publish cleanly.
	dir := filepath.Dir(in.DestJournal)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Report{}, err
	}
	tmp, err := os.CreateTemp(dir, ".split-publish-*.lcj")
	if err != nil {
		return Report{}, err
	}
	tmpPath := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Close(); err != nil {
		return Report{}, err
	}
	dest, _, err := journal.Open(tmpPath)
	if err != nil {
		return Report{}, err
	}
	if in.Fault != journal.FaultNone {
		dest.SetFault(in.Fault)
	}

	report := Report{SourceJournal: in.SourceJournal, DestJournal: in.DestJournal, FromGeneration: in.Plan.OldGeneration, ToGeneration: in.Plan.NewGeneration}

	// The plan is keyed by identity: every historical generation of a moved
	// identity follows the same target pool and address, preserving each
	// renewal chain while keeping its absolute deadlines unchanged.
	targetByIdentity := map[string]pools.SplitItem{}
	for _, item := range result.Items {
		targetByIdentity[item.Identity] = item
	}
	lastSeqByLease := map[string]uint64{}
	for _, e := range scan.Events {
		if e.Kind == journal.LeaseApplied && e.Lease != nil {
			lastSeqByLease[e.Lease.ID] = e.Sequence
		}
	}

	// Rewrite in source order. journal.Open numbers frames from 1 itself, so
	// the destination gets a fresh contiguous sequence.
	idTranslation := map[string]string{}
	for _, e := range scan.Events {
		if e.Kind != journal.LeaseApplied || e.Lease == nil {
			if err := dest.Append(journal.Event{Kind: e.Kind, At: e.At, Pools: e.Pools, Note: e.Note}); err != nil {
				dest.Close()
				return Report{}, fmt.Errorf("migration: copy event %d: %w", e.Sequence, err)
			}
			report.Replayed++
			continue
		}
		next, moved := rewriteLease(*e.Lease, targetByIdentity, in.Plan.NewGeneration, now)
		if moved {
			idTranslation[e.Lease.ID] = next.ID
			report.Rewritten++
			if targetByIdentity[next.Identity].Action == pools.Grandfather {
				report.Retained++
			}
		}
		// Translate the predecessor link when it pointed at a lease whose
		// pool-derived ID changed, keeping the renewal chain intact.
		if next.PreviousID != "" {
			if translated, ok := idTranslation[next.PreviousID]; ok {
				next.PreviousID = translated
			}
		}
		if err := dest.Append(journal.Event{Kind: journal.LeaseApplied, At: e.At, Lease: &next}); err != nil {
			dest.Close()
			return Report{}, fmt.Errorf("migration: write lease %s: %w", next.ID, err)
		}
		report.Replayed++
	}

	for _, l := range store.List() {
		if l.PoolID == in.Plan.OldPoolID && !l.Occupies(latest) {
			report.Terminal++
		}
	}

	bindings := make([]journal.MigrationBinding, 0, len(result.Items))
	for _, item := range result.Items {
		// The watermark must name the lease ID as it exists in the
		// destination, not the source. A Keep lease is re-derived for the new
		// pool; a grandfathered lease keeps its source ID. Recording the
		// wrong ID would make reopen verification silently skip the binding.
		targetLeaseID := item.LeaseID
		if item.Action != pools.Grandfather {
			occ, ok := store.ByIdentity(item.Identity)
			if !ok {
				dest.Close()
				return Report{}, fmt.Errorf("migration: occupying lease for %s vanished during publish", item.Identity)
			}
			targetLeaseID = leases.LeaseID(item.Identity, item.TargetPool, item.TargetResource, occ.Generation)
		}
		bindings = append(bindings, journal.MigrationBinding{
			LeaseID:       targetLeaseID,
			Identity:      item.Identity,
			FromPool:      item.PoolID,
			ToPool:        item.TargetPool,
			Resource:      item.TargetResource,
			Action:        string(item.Action),
			LeaseSequence: lastSeqByLease[item.LeaseID],
		})
	}
	sort.Slice(bindings, func(i, j int) bool { return bindings[i].LeaseID < bindings[j].LeaseID })

	mark := journal.MigrationRecord{
		FromGeneration: in.Plan.OldGeneration,
		ToGeneration:   in.Plan.NewGeneration,
		SourcePool:     in.Plan.OldPoolID,
		Bindings:       bindings,
		PublishedAt:    now,
	}
	// Watermark is the commit point: once this frame syncs the split is
	// durably staged; the rename publishes it and a reopen must never
	// re-enter the old boundary.
	if err := dest.Append(journal.Event{Kind: journal.PoolMigration, At: now, Migration: &mark}); err != nil {
		dest.Close()
		return Report{}, fmt.Errorf("migration: watermark: %w", err)
	}
	if err := dest.Close(); err != nil {
		return Report{}, err
	}

	verify, err := journal.Scan(tmpPath)
	if err != nil {
		return Report{}, fmt.Errorf("migration: verify staged journal: %w", err)
	}
	marks := journal.MigrationsIn(verify.Events)
	if len(marks) != 1 {
		return Report{}, fmt.Errorf("migration: staged journal holds %d watermarks, want 1", len(marks))
	}
	if err := verifyLeaseContinuity(scan.Events, verify.Events, targetByIdentity, in.Plan); err != nil {
		return Report{}, err
	}
	if err := os.Rename(tmpPath, in.DestJournal); err != nil {
		return Report{}, fmt.Errorf("migration: publish rename: %w", err)
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	committed = true

	report.Bindings = bindings
	report.Watermark = marks[0]
	return report, nil
}

// rewriteLease moves one lease event into the new boundary when its identity
// is covered by the split plan.
//
// Keep: the address and all absolute timing are preserved while pool
// ownership moves to a new half, so the pool-derived lease ID and predecessor
// link are recomputed.
// Grandfather: the retired pool, address, and lease ID all stay unchanged; the
// lease simply renews in the legacy-only pool until it expires.
func rewriteLease(l leases.Lease, targets map[string]pools.SplitItem, newGeneration uint64, now time.Time) (leases.Lease, bool) {
	item, ok := targets[l.Identity]
	if !ok {
		return l, false
	}
	out := l
	out.PoolGeneration = newGeneration
	out.UpdatedAt = now
	if item.Action == pools.Grandfather {
		// Retain the original pool, resource and lease ID; the old pool is
		// flagged legacy-only in the new config.
		out.PoolID = l.PoolID
		out.Resource = l.Resource
		out.ID = l.ID
		out.Reason = "grandfathered by pool split; retained until expiry"
		return out, true
	}
	out.PoolID = item.TargetPool
	out.Resource = item.TargetResource
	out.Reason = "pool split generation boundary"
	// Recompute the pool-derived ID for the new pool while keeping the same
	// lease generation number, so the identity renewal chain stays intact.
	out.ID = leases.LeaseID(out.Identity, out.PoolID, out.Resource, out.Generation)
	return out, true
}

// verifyLeaseContinuity proves the destination kept every source lease
// generation, moved only planned identities, preserved each address and
// deadline, and renumbered events contiguously.
func verifyLeaseContinuity(src, dst []journal.Event, targets map[string]pools.SplitItem, plan pools.SplitPlan) error {
	srcLeases := map[string]leases.Lease{}
	var srcOrder []string
	for _, e := range src {
		if e.Kind == journal.LeaseApplied && e.Lease != nil {
			srcLeases[e.Lease.ID] = *e.Lease
			srcOrder = append(srcOrder, e.Lease.ID)
		}
	}
	dstLeases := map[string]leases.Lease{}
	var dstLeaseCount int
	var expectedSeq uint64 = 1
	for _, e := range dst {
		if e.Sequence != expectedSeq {
			return fmt.Errorf("migration: destination sequence gap at %d, want %d", e.Sequence, expectedSeq)
		}
		expectedSeq++
		if e.Kind == journal.LeaseApplied && e.Lease != nil {
			dstLeases[e.Lease.ID] = *e.Lease
			dstLeaseCount++
		}
	}
	if dstLeaseCount != len(srcLeases) {
		return fmt.Errorf("migration: lease count changed %d -> %d", len(srcLeases), dstLeaseCount)
	}
	// Map old lease IDs to their rewritten counterparts by identity+generation.
	byIdentityGen := map[string]leases.Lease{}
	for _, l := range dstLeases {
		byIdentityGen[l.Identity+"#"+fmt.Sprint(l.Generation)] = l
	}
	for _, oldID := range srcOrder {
		original := srcLeases[oldID]
		got, ok := byIdentityGen[original.Identity+"#"+fmt.Sprint(original.Generation)]
		if !ok {
			return fmt.Errorf("migration: lease %s missing from destination", original.ID)
		}
		if item, planned := targets[original.Identity]; planned {
			if got.Resource != original.Resource || got.Resource != item.TargetResource {
				return fmt.Errorf("migration: lease %s address changed", original.ID)
			}
			if item.Action == pools.Grandfather {
				if got.PoolID != original.PoolID || got.ID != original.ID {
					return fmt.Errorf("migration: grandfathered lease %s changed pool or id", original.ID)
				}
			} else if got.PoolID != item.TargetPool {
				return fmt.Errorf("migration: lease %s landed in %s, want %s", original.ID, got.PoolID, item.TargetPool)
			}
			if !got.AcquiredAt.Equal(original.AcquiredAt) || !got.ExpiresAt.Equal(original.ExpiresAt) || !got.T1At.Equal(original.T1At) || !got.T2At.Equal(original.T2At) {
				return fmt.Errorf("migration: lease %s deadlines shifted", original.ID)
			}
			if got.PoolGeneration != plan.NewGeneration {
				return fmt.Errorf("migration: lease %s pool generation %d, want %d", original.ID, got.PoolGeneration, plan.NewGeneration)
			}
			if got.ID != leases.LeaseID(got.Identity, got.PoolID, got.Resource, got.Generation) {
				return fmt.Errorf("migration: lease %s has non-derived id", original.ID)
			}
		} else if got.PoolID != original.PoolID || got.Resource != original.Resource {
			return fmt.Errorf("migration: unrelated lease %s was rewritten", original.ID)
		}
	}
	return nil
}
