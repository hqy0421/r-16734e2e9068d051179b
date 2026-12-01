package migration

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
)

const (
	sourcePool = "lab-v4"
	subnet     = "10.44.0.0/24"
	poolA      = "lab-v4-a"
	poolB      = "lab-v4-b"
)

func testPlan() pools.SplitPlan {
	return pools.SplitPlan{
		OldGeneration: 1,
		NewGeneration: 2,
		OldPoolID:     sourcePool,
		TargetSubnet:  subnet,
		Low:           pools.RangeBound{PoolID: poolA, Start: "10.44.0.10", End: "10.44.0.100"},
		High:          pools.RangeBound{PoolID: poolB, Start: "10.44.0.101", End: "10.44.0.200", RelayCircuit: "rack-7"},
	}
}

// seedJournal writes two active source-pool leases (one per half) plus a
// renewal chain for the first, and an unrelated pool lease that must be
// carried verbatim.
func seedJournal(t *testing.T, path string, now time.Time) {
	t.Helper()
	log, _, err := journal.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	leaseHour := time.Hour
	mkActive := func(identity, resource string) leases.Lease {
		l := leases.Lease{
			Generation: 1, Identity: identity, ClientID: identity, BindingID: "eth0",
			Family: "ipv4", PoolID: sourcePool, PoolGeneration: 1, Resource: resource, State: leases.Active,
			AcquiredAt: now, T1At: now.Add(leaseHour / 2), T2At: now.Add(leaseHour * 7 / 8),
			ExpiresAt: now.Add(leaseHour), UpdatedAt: now,
		}
		l.ID = leases.LeaseID(identity, sourcePool, resource, 1)
		return l
	}
	low := mkActive("4:a:eth0", "10.44.0.10")
	high := mkActive("4:b:eth0", "10.44.0.150")
	high.AcquiredAt = now.Add(time.Second)
	high.T1At = high.AcquiredAt.Add(leaseHour / 2)
	high.T2At = high.AcquiredAt.Add(leaseHour * 7 / 8)
	high.ExpiresAt = high.AcquiredAt.Add(leaseHour)
	high.UpdatedAt = high.AcquiredAt
	high.ID = leases.LeaseID(high.Identity, sourcePool, high.Resource, 1)
	other := low
	other.Identity = "4:c:eth0"
	other.ClientID = "4:c:eth0"
	other.PoolID = "other-v4"
	other.Resource = "10.55.0.10"
	other.AcquiredAt = now.Add(2 * time.Second)
	other.T1At = other.AcquiredAt.Add(leaseHour / 2)
	other.T2At = other.AcquiredAt.Add(leaseHour * 7 / 8)
	other.ExpiresAt = other.AcquiredAt.Add(leaseHour)
	other.UpdatedAt = other.AcquiredAt
	other.ID = leases.LeaseID(other.Identity, other.PoolID, other.Resource, 1)
	for _, l := range []leases.Lease{low, high, other} {
		l := l
		if err := log.Append(journal.Event{Kind: journal.LeaseApplied, At: now, Lease: &l}); err != nil {
			t.Fatal(err)
		}
	}
	// A renewal generation for the low-half lease: predecessor chain must
	// survive the pool change.
	renewed, err := leases.RenewLease(low, now.Add(time.Minute), leaseHour, "renew")
	if err != nil {
		t.Fatal(err)
	}
	if err := log.Append(journal.Event{Kind: journal.LeaseApplied, At: now.Add(time.Minute), Lease: &renewed}); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPublishSplitsAndPinsWatermark(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.lcj")
	dst := filepath.Join(dir, "dst.lcj")
	now := time.Unix(2000, 0).UTC()
	seedJournal(t, src, now)

	report, err := Publish(Input{SourceJournal: src, DestJournal: dst, Plan: testPlan(), Now: now.Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if report.Rewritten != 3 { // two generations of low identity + the high identity
		t.Fatalf("rewritten=%d", report.Rewritten)
	}
	if report.Retained != 0 || report.Blocking != nil {
		t.Fatalf("report=%#v", report)
	}

	scan, err := journal.Scan(dst)
	if err != nil {
		t.Fatal(err)
	}
	marks := journal.MigrationsIn(scan.Events)
	if len(marks) != 1 {
		t.Fatalf("watermarks=%d", len(marks))
	}
	if marks[0].FromGeneration != 1 || marks[0].ToGeneration != 2 || marks[0].SourcePool != sourcePool {
		t.Fatalf("mark=%#v", marks[0])
	}
	// Single ownership inside the watermark.
	owner := map[string]string{}
	for _, b := range marks[0].Bindings {
		key := b.ToPool + "|" + b.Resource
		if prior, ok := owner[key]; ok && prior != b.LeaseID {
			t.Fatalf("double owner %s: %s vs %s", key, prior, b.LeaseID)
		}
		owner[key] = b.LeaseID
	}

	// The destination replays into a lease store and the moved leases keep
	// their addresses with the new pool ids.
	store := leases.NewStore()
	for _, e := range scan.Events {
		if e.Kind == journal.LeaseApplied && e.Lease != nil {
			if err := store.Apply(*e.Lease); err != nil {
				t.Fatalf("replay %d: %v", e.Sequence, err)
			}
		}
	}
	low, ok := store.ByIdentity("4:a:eth0")
	if !ok {
		t.Fatal("low identity missing")
	}
	if low.PoolID != poolA || low.Resource != "10.44.0.10" || low.PoolGeneration != 2 {
		t.Fatalf("low lease=%#v", low)
	}
	if low.PreviousID == "" {
		t.Fatal("renewal predecessor link was lost")
	}
	// The predecessor generation was superseded in the store, so verify the
	// translated chain against the durable event history instead.
	historyByID := map[string]leases.Lease{}
	for _, e := range scan.Events {
		if e.Kind == journal.LeaseApplied {
			historyByID[e.Lease.ID] = *e.Lease
		}
	}
	prev, ok := historyByID[low.PreviousID]
	if !ok {
		t.Fatal("translated predecessor is absent from destination history")
	}
	if prev.PoolID != poolA || prev.Generation != low.Generation-1 {
		t.Fatalf("predecessor pool/generation wrong: %#v", prev)
	}
	high, _ := store.ByIdentity("4:b:eth0")
	if high.PoolID != poolB || high.Resource != "10.44.0.150" {
		t.Fatalf("high lease=%#v", high)
	}
	other, _ := store.ByIdentity("4:c:eth0")
	if other.PoolID != "other-v4" || other.Resource != "10.55.0.10" {
		t.Fatalf("unrelated lease rewritten: %#v", other)
	}
}

func TestPublishRefusesReenteringMigratedBoundary(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.lcj")
	dst := filepath.Join(dir, "dst.lcj")
	now := time.Unix(2000, 0).UTC()
	seedJournal(t, src, now)
	if _, err := Publish(Input{SourceJournal: src, DestJournal: dst, Plan: testPlan(), Now: now}); err != nil {
		t.Fatal(err)
	}
	// A second publish from the already-migrated destination must fail even
	// though the output name is fresh: the watermark pins the boundary.
	again := filepath.Join(dir, "again.lcj")
	if _, err := Publish(Input{SourceJournal: dst, DestJournal: again, Plan: testPlan(), Now: now}); err == nil {
		t.Fatal("republish across the same boundary was accepted")
	}
}

func TestPublishBlocksUnmappedByDefault(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.lcj")
	dst := filepath.Join(dir, "dst.lcj")
	now := time.Unix(2000, 0).UTC()
	seedJournal(t, src, now)
	// Add a lease at 10.44.0.201, outside both halves.
	log, _, _ := journal.Open(src)
	l := leases.Lease{Generation: 1, Identity: "4:z:eth0", ClientID: "4:z:eth0", BindingID: "eth0", Family: "ipv4", PoolID: sourcePool, PoolGeneration: 1, Resource: "10.44.0.201", State: leases.Active, AcquiredAt: now, T1At: now.Add(30 * time.Minute), T2At: now.Add(52 * time.Minute), ExpiresAt: now.Add(time.Hour), UpdatedAt: now}
	l.ID = leases.LeaseID(l.Identity, sourcePool, l.Resource, 1)
	if err := log.Append(journal.Event{Kind: journal.LeaseApplied, At: now, Lease: &l}); err != nil {
		t.Fatal(err)
	}
	log.Close()

	report, err := Publish(Input{SourceJournal: src, DestJournal: dst, Plan: testPlan(), Now: now})
	if err == nil {
		t.Fatal("expected blocking error")
	}
	if len(report.Blocking) != 1 || report.Blocking[0].Resource != "10.44.0.201" {
		t.Fatalf("blocking=%#v", report.Blocking)
	}
	if _, statErr := os.Stat(dst); !os.IsNotExist(statErr) {
		t.Fatal("destination must not appear when publish is blocked")
	}

	// With retain_unmapped the same input publishes and grandfathers.
	plan := testPlan()
	plan.RetainUnmapped = true
	retainedDst := filepath.Join(dir, "retained.lcj")
	report, err = Publish(Input{SourceJournal: src, DestJournal: retainedDst, Plan: plan, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if report.Retained != 1 {
		t.Fatalf("retained=%d", report.Retained)
	}
	scan, _ := journal.Scan(retainedDst)
	store := leases.NewStore()
	for _, e := range scan.Events {
		if e.Kind == journal.LeaseApplied {
			_ = store.Apply(*e.Lease)
		}
	}
	got, ok := store.ByIdentity("4:z:eth0")
	if !ok || got.PoolID != sourcePool || got.Resource != "10.44.0.201" {
		t.Fatalf("grandfathered lease=%#v ok=%t", got, ok)
	}
}

func TestPublishCrashLeavesNoDestinationAndRerunSucceeds(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.lcj")
	dst := filepath.Join(dir, "dst.lcj")
	now := time.Unix(2000, 0).UTC()
	seedJournal(t, src, now)

	_, err := Publish(Input{SourceJournal: src, DestJournal: dst, Plan: testPlan(), Now: now, Fault: journal.FaultBeforeSync})
	if err == nil {
		t.Fatal("expected injected fault")
	}
	if _, statErr := os.Stat(dst); !os.IsNotExist(statErr) {
		t.Fatal("crashed publish left a destination behind")
	}
	// Only the ignored temp file may remain, never a readable destination.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.Name() == filepath.Base(dst) {
			t.Fatal("destination file appeared despite crash")
		}
	}
	// Rerun from the same watermark succeeds cleanly.
	report, err := Publish(Input{SourceJournal: src, DestJournal: dst, Plan: testPlan(), Now: now})
	if err != nil {
		t.Fatalf("rerun failed: %v", err)
	}
	if len(report.Watermark.Bindings) == 0 {
		t.Fatal("rerun produced no watermark")
	}
}

func TestPublishRejectsExistingDestination(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.lcj")
	dst := filepath.Join(dir, "dst.lcj")
	now := time.Unix(2000, 0).UTC()
	seedJournal(t, src, now)
	if err := os.WriteFile(dst, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Publish(Input{SourceJournal: src, DestJournal: dst, Plan: testPlan(), Now: now}); err == nil {
		t.Fatal("existing destination was overwritten")
	}
	if _, err := Publish(Input{SourceJournal: src, DestJournal: src, Plan: testPlan(), Now: now}); err == nil {
		t.Fatal("in-place migration was accepted")
	}
}

// TestPublishMovesOccupyingOffer ensures an unactivated offer still holds its
// address across the boundary: the offer occupies the resource, so it must be
// mapped and the destination must keep claiming that exact address.
func TestPublishMovesOccupyingOffer(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.lcj")
	dst := filepath.Join(dir, "src2.lcj")
	now := time.Unix(4000, 0).UTC()

	log, _, err := journal.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	offer := leases.Lease{
		Generation: 1, Identity: "4:o:eth0", ClientID: "o", BindingID: "eth0",
		Family: "ipv4", PoolID: sourcePool, PoolGeneration: 1, Resource: "10.44.0.20",
		State: leases.Offered, OfferToken: "tok-1", TransactionID: 7,
		ExpiresAt: now.Add(30 * time.Second), UpdatedAt: now,
	}
	offer.ID = leases.LeaseID(offer.Identity, sourcePool, offer.Resource, 1)
	if err := log.Append(journal.Event{Kind: journal.LeaseApplied, At: now, Lease: &offer}); err != nil {
		t.Fatal(err)
	}
	log.Close()

	report, err := Publish(Input{SourceJournal: src, DestJournal: dst, Plan: testPlan(), Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if report.Rewritten != 1 {
		t.Fatalf("rewritten=%d, want 1", report.Rewritten)
	}
	scan, _ := journal.Scan(dst)
	store := leases.NewStore()
	pm := mustManager(t)
	for _, e := range scan.Events {
		if e.Kind != journal.LeaseApplied {
			continue
		}
		if err := store.Apply(*e.Lease); err != nil {
			t.Fatal(err)
		}
		if e.Lease.Occupies(now) {
			if err := pm.Claim(e.Lease.PoolID, e.Lease.Resource, e.Lease.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	got, ok := store.ByIdentity("4:o:eth0")
	if !ok {
		t.Fatal("offer missing after migration")
	}
	if got.State != leases.Offered || got.Resource != "10.44.0.20" || got.PoolID != poolA {
		t.Fatalf("offer=%#v", got)
	}
	if owner, ok := pm.Owner(poolA, "10.44.0.20"); !ok || owner != got.ID {
		t.Fatal("offer address is not claimed after migration")
	}
	// The allocator must skip the offered address and hand out a different one.
	cand, err := pm.Candidate(poolA, "4:new:eth0", "")
	if err != nil {
		t.Fatal(err)
	}
	if cand == "10.44.0.20" {
		t.Fatal("allocator reused the migrated offer address")
	}
}
