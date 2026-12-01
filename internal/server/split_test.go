package server

import (
	"io"
	"path/filepath"
	"testing"
	"time"

	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/migration"
	"leasecanvas/internal/pools"
	"leasecanvas/internal/wire"
)

func splitBaseConfig(dir string) Config {
	return Config{
		ServerID: "s", Listen: "127.0.0.1:0", JournalPath: filepath.Join(dir, "gen1.lcj"),
		OfferSeconds: 10, SweepMilliseconds: 10,
		Pools: pools.Config{Generation: 1, Pools: []pools.PoolConfig{{
			ID: "lab-v4", Family: pools.IPv4, Subnet: "10.44.0.0/24",
			Start: "10.44.0.10", End: "10.44.0.200",
			DefaultLease: 3600, MinimumLease: 60, MaximumLease: 86400,
		}}},
	}
}

func splitPlanCfg() pools.SplitPlan {
	return pools.SplitPlan{
		OldGeneration: 1, NewGeneration: 2, OldPoolID: "lab-v4", TargetSubnet: "10.44.0.0/24",
		Low:  pools.RangeBound{PoolID: "lab-v4-a", Start: "10.44.0.10", End: "10.44.0.100"},
		High: pools.RangeBound{PoolID: "lab-v4-b", Start: "10.44.0.101", End: "10.44.0.200", RelayCircuit: "rack-7"},
	}
}

// TestSplitMigrationEndToEnd drives the full requirement: split one pool into
// two, publish a new generation, reopen, confirm the old lease renews at the
// same address, new requests enter only the new boundary, and the recovered
// watermark matches the durable journal.
func TestSplitMigrationEndToEnd(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	dir := t.TempDir()
	cfg := splitBaseConfig(dir)

	// Generation 1: allocate a lease that lands in the low half.
	svc, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "a", BindingID: "eth0"}
	offer, err := svc.Handle(d, wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	if offer.Assigned != "10.44.0.10" {
		t.Fatalf("first allocation %s, want 10.44.0.10", offer.Assigned)
	}
	r := d
	r.Type = wire.Request
	r.Requested = offer.Assigned
	r.OfferToken = offer.OfferToken
	ack, err := svc.Handle(r, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("ack=%#v err=%v", ack, err)
	}
	svc.Close()

	// Publish the split into a new journal.
	dst := filepath.Join(dir, "gen2.lcj")
	report, err := migration.Publish(migration.Input{
		SourceJournal: cfg.JournalPath, DestJournal: dst, Plan: splitPlanCfg(), Now: clock.now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Watermark.Bindings) != 1 {
		t.Fatalf("bindings=%#v", report.Watermark.Bindings)
	}

	// Build the generation-2 config and reopen against the new journal.
	from := cfg.Pools
	bindings := []pools.SplitBinding{{LeaseID: report.Watermark.Bindings[0].LeaseID, Identity: "4:a:eth0", PoolID: "lab-v4", Resource: "10.44.0.10"}}
	planResult, err := pools.PlanSplit(splitPlanCfg(), bindings)
	if err != nil {
		t.Fatal(err)
	}
	newPools, err := pools.SplitConfig(from, splitPlanCfg(), planResult)
	if err != nil {
		t.Fatal(err)
	}
	gen2 := cfg
	gen2.JournalPath = dst
	gen2.Pools = newPools

	reopened, scan, err := Open(gen2, clock, io.Discard)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if len(reopened.Migrations()) != 1 {
		t.Fatalf("watermark not recovered: %#v", reopened.Migrations())
	}
	if len(scan.Events) != 3 { // offer + activate + watermark
		t.Fatalf("events=%d", len(scan.Events))
	}

	// The migrated lease is still occupied at the same address, now owned by
	// the low-half pool.
	current, ok := reopened.Store().ByIdentity("4:a:eth0")
	if !ok || current.Resource != "10.44.0.10" || current.PoolID != "lab-v4-a" {
		t.Fatalf("migrated lease=%#v ok=%t", current, ok)
	}
	// The watermark must name the destination lease id, so reopen
	// verification actually tracks the binding instead of silently skipping.
	mark := reopened.Migrations()[0]
	if len(mark.Bindings) != 1 || mark.Bindings[0].LeaseID != current.ID {
		t.Fatalf("watermark lease id %v does not match reopened lease %s", mark.Bindings, current.ID)
	}
	if owner, ok := reopened.Pools().Owner("lab-v4-a", "10.44.0.10"); !ok || owner != current.ID {
		t.Fatal("migrated address lost its claim")
	}

	// Renewal keeps the same pool and address.
	renew := wire.Message{Type: wire.Renew, Family: wire.IPv4, TransactionID: 2, ClientID: "a", BindingID: "eth0", Requested: "10.44.0.10", ServerID: "s", LeaseSeconds: 7200}
	renewAck, err := reopened.Handle(renew, wireAddr())
	if err != nil || renewAck.Type != wire.Ack {
		t.Fatalf("renew=%#v err=%v", renewAck, err)
	}
	if renewAck.Assigned != "10.44.0.10" || renewAck.PoolID != "lab-v4-a" {
		t.Fatalf("renewal moved: %#v", renewAck)
	}

	// A brand-new identity can only land in a new half, never the old pool.
	clock.now = clock.now.Add(time.Second)
	fresh := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 3, ClientID: "fresh", BindingID: "eth0"}
	freshOffer, err := reopened.Handle(fresh, wireAddr())
	if err != nil || freshOffer.Type != wire.Offer {
		t.Fatalf("fresh offer=%#v err=%v", freshOffer, err)
	}
	if freshOffer.PoolID != "lab-v4-a" && freshOffer.PoolID != "lab-v4-b" {
		t.Fatalf("new request entered pool %s", freshOffer.PoolID)
	}
	if freshOffer.Assigned == "10.44.0.10" {
		t.Fatal("allocator handed out the already-migrated address")
	}
	if !reopened.Pools().Allocatable(freshOffer.PoolID) {
		t.Fatal("new request landed in a non-allocatable pool")
	}
}

// TestGrandfatheredLeaseReopensInLegacyPool proves an unmappable lease is
// retained until expiry in a legacy-only pool: it still renews in place, but
// that pool can never receive a new allocation.
func TestGrandfatheredLeaseReopensInLegacyPool(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	dir := t.TempDir()
	cfg := splitBaseConfig(dir)
	svc, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	// Plan a split with a one-address gap (10.44.0.101) that neither half
	// covers; occupy that gap so it must be grandfathered.
	gapPlan := pools.SplitPlan{
		OldGeneration: 1, NewGeneration: 2, OldPoolID: "lab-v4", TargetSubnet: "10.44.0.0/24",
		Low:            pools.RangeBound{PoolID: "lab-v4-a", Start: "10.44.0.10", End: "10.44.0.100"},
		High:           pools.RangeBound{PoolID: "lab-v4-b", Start: "10.44.0.102", End: "10.44.0.200", RelayCircuit: "rack-7"},
		RetainUnmapped: true,
	}
	d := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 1, ClientID: "g", BindingID: "eth0", Requested: "10.44.0.101"}
	offer, err := svc.Handle(d, wireAddr())
	if err != nil || offer.Type != wire.Offer || offer.Assigned != "10.44.0.101" {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	r := d
	r.Type = wire.Request
	r.OfferToken = offer.OfferToken
	if _, err := svc.Handle(r, wireAddr()); err != nil {
		t.Fatal(err)
	}
	svc.Close()

	dst := filepath.Join(dir, "gen2.lcj")
	if _, err := migration.Publish(migration.Input{SourceJournal: cfg.JournalPath, DestJournal: dst, Plan: gapPlan, Now: clock.now}); err != nil {
		t.Fatal(err)
	}
	bindings := []pools.SplitBinding{{Identity: "4:g:eth0", PoolID: "lab-v4", Resource: "10.44.0.101"}}
	planResult, err := pools.PlanSplit(gapPlan, bindings)
	if err != nil {
		t.Fatal(err)
	}
	if planResult.Retained != 1 || planResult.Items[0].Action != pools.Grandfather {
		t.Fatalf("plan=%#v", planResult)
	}
	newPools, err := pools.SplitConfig(cfg.Pools, gapPlan, planResult)
	if err != nil {
		t.Fatal(err)
	}
	gen2 := cfg
	gen2.JournalPath = dst
	gen2.Pools = newPools
	reopened, _, err := Open(gen2, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	if reopened.Pools().Allocatable("lab-v4") {
		t.Fatal("legacy pool must not be allocatable")
	}
	legacy, ok := reopened.Store().ByIdentity("4:g:eth0")
	if !ok || legacy.PoolID != "lab-v4" || legacy.Resource != "10.44.0.101" {
		t.Fatalf("grandfathered lease=%#v ok=%t", legacy, ok)
	}
	// Renewal in the legacy pool still works.
	renew := wire.Message{Type: wire.Renew, Family: wire.IPv4, TransactionID: 2, ClientID: "g", BindingID: "eth0", Requested: "10.44.0.101", ServerID: "s", LeaseSeconds: 3600}
	ack, err := reopened.Handle(renew, wireAddr())
	if err != nil || ack.Type != wire.Ack || ack.Assigned != "10.44.0.101" || ack.PoolID != "lab-v4" {
		t.Fatalf("legacy renew=%#v err=%v", ack, err)
	}
	// A fresh request must avoid the legacy pool and the retained address.
	fresh := wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: 3, ClientID: "new", BindingID: "eth0"}
	fo, err := reopened.Handle(fresh, wireAddr())
	if err != nil || fo.Type != wire.Offer {
		t.Fatalf("fresh=%#v err=%v", fo, err)
	}
	if fo.PoolID == "lab-v4" || fo.Assigned == "10.44.0.101" {
		t.Fatalf("fresh request leaked into legacy space: %#v", fo)
	}
}

func newGuardService(t *testing.T) (*Service, time.Time) {
	t.Helper()
	now := time.Unix(3000, 0).UTC()
	pm, err := pools.NewManager(pools.Config{Generation: 2, Pools: []pools.PoolConfig{{
		ID: "lab-v4-a", Family: pools.IPv4, Subnet: "10.44.0.0/24",
		Start: "10.44.0.10", End: "10.44.0.100",
		DefaultLease: 3600, MinimumLease: 60, MaximumLease: 86400,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return &Service{
		clock:  &fakeClock{now: now},
		pools:  pm,
		leases: leases.NewStore(),
	}, now
}

func occupyingLease(id, identity, pool, resource string, gen, poolGen uint64, now time.Time) leases.Lease {
	return leases.Lease{
		ID: id, Generation: gen, Identity: identity, ClientID: identity, BindingID: "eth0",
		Family: "ipv4", PoolID: pool, PoolGeneration: poolGen, Resource: resource, State: leases.Active,
		AcquiredAt: now, T1At: now.Add(30 * time.Minute), T2At: now.Add(52 * time.Minute),
		ExpiresAt: now.Add(time.Hour), UpdatedAt: now,
	}
}

func TestMigrationWatermarkGuardAcceptsConsistentState(t *testing.T) {
	s, now := newGuardService(t)
	l := occupyingLease("lease-new", "4:a:eth0", "lab-v4-a", "10.44.0.10", 3, 2, now)
	if err := s.leases.Apply(l); err != nil {
		t.Fatal(err)
	}
	if err := s.pools.Claim("lab-v4-a", "10.44.0.10", l.ID); err != nil {
		t.Fatal(err)
	}
	s.migrations = []journal.MigrationRecord{{
		FromGeneration: 1, ToGeneration: 2, SourcePool: "lab-v4", PublishedAt: now,
		Bindings: []journal.MigrationBinding{{LeaseID: l.ID, Identity: l.Identity, FromPool: "lab-v4", ToPool: "lab-v4-a", Resource: "10.44.0.10", Action: string(pools.Keep)}},
	}}
	if err := s.verifyMigrationWatermarks(now); err != nil {
		t.Fatalf("consistent state rejected: %v", err)
	}
}

func TestMigrationWatermarkGuardRejectsDrift(t *testing.T) {
	s, now := newGuardService(t)
	// Lease drifted to a different resource than the watermark pins.
	l := occupyingLease("lease-new", "4:a:eth0", "lab-v4-a", "10.44.0.20", 3, 2, now)
	if err := s.leases.Apply(l); err != nil {
		t.Fatal(err)
	}
	if err := s.pools.Claim("lab-v4-a", "10.44.0.20", l.ID); err != nil {
		t.Fatal(err)
	}
	s.migrations = []journal.MigrationRecord{{
		FromGeneration: 1, ToGeneration: 2, SourcePool: "lab-v4", PublishedAt: now,
		Bindings: []journal.MigrationBinding{{LeaseID: l.ID, ToPool: "lab-v4-a", Resource: "10.44.0.10", Action: string(pools.Keep)}},
	}}
	if err := s.verifyMigrationWatermarks(now); err == nil {
		t.Fatal("drifted lease was accepted against the watermark")
	}
}

func TestMigrationWatermarkGuardRejectsDoubleAssignment(t *testing.T) {
	s, now := newGuardService(t)
	s.migrations = []journal.MigrationRecord{{
		FromGeneration: 1, ToGeneration: 2, SourcePool: "lab-v4", PublishedAt: now,
		Bindings: []journal.MigrationBinding{
			{LeaseID: "l1", ToPool: "lab-v4-a", Resource: "10.44.0.10", Action: string(pools.Keep)},
			{LeaseID: "l2", ToPool: "lab-v4-a", Resource: "10.44.0.10", Action: string(pools.Keep)},
		},
	}}
	if err := s.verifyMigrationWatermarks(now); err == nil {
		t.Fatal("watermark assigning one address twice was accepted")
	}
}
