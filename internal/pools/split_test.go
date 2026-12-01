package pools

import (
	"net/netip"
	"testing"
)

func splitPlanForTest() SplitPlan {
	return SplitPlan{
		OldGeneration: 1,
		NewGeneration: 2,
		OldPoolID:     "lab-v4",
		TargetSubnet:  "10.44.0.0/24",
		Low:           RangeBound{PoolID: "lab-v4-a", Start: "10.44.0.10", End: "10.44.0.100"},
		High:          RangeBound{PoolID: "lab-v4-b", Start: "10.44.0.101", End: "10.44.0.200", RelayCircuit: "rack-7"},
	}
}

func TestPlanSplitMapsEachAddressOnce(t *testing.T) {
	plan := splitPlanForTest()
	bindings := []SplitBinding{
		{LeaseID: "l1", Identity: "4:a:eth0", PoolID: "lab-v4", Resource: "10.44.0.10"},
		{LeaseID: "l2", Identity: "4:b:eth0", PoolID: "lab-v4", Resource: "10.44.0.100"},
		{LeaseID: "l3", Identity: "4:c:eth0", PoolID: "lab-v4", Resource: "10.44.0.101"},
		{LeaseID: "l4", Identity: "4:d:eth0", PoolID: "lab-v4", Resource: "10.44.0.200"},
	}
	result, err := PlanSplit(plan, bindings)
	if err != nil {
		t.Fatal(err)
	}
	if result.Blocking != 0 || result.Retained != 0 {
		t.Fatalf("unexpected blocking=%d retained=%d", result.Blocking, result.Retained)
	}
	want := map[string]string{
		"10.44.0.10":  "lab-v4-a",
		"10.44.0.100": "lab-v4-a",
		"10.44.0.101": "lab-v4-b",
		"10.44.0.200": "lab-v4-b",
	}
	for _, item := range result.Items {
		if item.Action != Keep {
			t.Fatalf("item %s action %s", item.LeaseID, item.Action)
		}
		if item.TargetResource != item.Resource {
			t.Fatalf("address changed for %s", item.LeaseID)
		}
		if got := want[item.Resource]; got != item.TargetPool {
			t.Fatalf("resource %s -> pool %s, want %s", item.Resource, item.TargetPool, got)
		}
	}
}

func TestPlanSplitRejectsOverlappingHalves(t *testing.T) {
	plan := splitPlanForTest()
	plan.High.Start = "10.44.0.100" // collides with low end
	if _, err := PlanSplit(plan, nil); err == nil {
		t.Fatal("expected overlap error")
	}
}

func TestPlanSplitUnmappedBlocksByDefault(t *testing.T) {
	plan := splitPlanForTest()
	// 10.44.0.201 is inside the subnet but in neither half.
	bindings := []SplitBinding{{LeaseID: "lx", Identity: "4:x:eth0", PoolID: "lab-v4", Resource: "10.44.0.201"}}
	result, err := PlanSplit(plan, bindings)
	if err != nil {
		t.Fatal(err)
	}
	if result.Blocking != 1 || result.Items[0].Action != Reject {
		t.Fatalf("result=%#v", result)
	}
}

func TestPlanSplitUnmappedGrandfatheredWhenRequested(t *testing.T) {
	plan := splitPlanForTest()
	plan.RetainUnmapped = true
	bindings := []SplitBinding{{LeaseID: "lx", Identity: "4:x:eth0", PoolID: "lab-v4", Resource: "10.44.0.201"}}
	result, err := PlanSplit(plan, bindings)
	if err != nil {
		t.Fatal(err)
	}
	if result.Blocking != 0 || result.Retained != 1 {
		t.Fatalf("result=%#v", result)
	}
	item := result.Items[0]
	if item.Action != Grandfather || item.TargetPool != "lab-v4" || item.TargetResource != "10.44.0.201" {
		t.Fatalf("item=%#v", item)
	}
}

func TestPlanSplitRejectsDuplicateResource(t *testing.T) {
	plan := splitPlanForTest()
	bindings := []SplitBinding{
		{LeaseID: "l1", Identity: "4:a:eth0", PoolID: "lab-v4", Resource: "10.44.0.10"},
		{LeaseID: "l2", Identity: "4:b:eth0", PoolID: "lab-v4", Resource: "10.44.0.10"},
	}
	result, err := PlanSplit(plan, bindings)
	if err != nil {
		t.Fatal(err)
	}
	if result.Blocking != 1 {
		t.Fatalf("expected one duplicate blocker, got %#v", result)
	}
}

func TestAssertSplitOwnershipFlagsDoubleOwner(t *testing.T) {
	items := []SplitItem{
		{SplitBinding: SplitBinding{LeaseID: "l1"}, Action: Keep, TargetPool: "a", TargetResource: "10.0.0.1"},
		{SplitBinding: SplitBinding{LeaseID: "l2"}, Action: Keep, TargetPool: "a", TargetResource: "10.0.0.1"},
	}
	if err := AssertSplitOwnership(items); err == nil {
		t.Fatal("expected single-ownership violation")
	}
	// The same lease re-asserting its own resource is fine.
	ok := []SplitItem{
		{SplitBinding: SplitBinding{LeaseID: "l1"}, Action: Keep, TargetPool: "a", TargetResource: "10.0.0.1"},
		{SplitBinding: SplitBinding{LeaseID: "l1"}, Action: Keep, TargetPool: "a", TargetResource: "10.0.0.1"},
	}
	if err := AssertSplitOwnership(ok); err != nil {
		t.Fatalf("self-ownership rejected: %v", err)
	}
}

func TestPlanSplitRejectsForeignPoolAndOutsideSubnet(t *testing.T) {
	plan := splitPlanForTest()
	bindings := []SplitBinding{
		{LeaseID: "l1", Identity: "4:a:eth0", PoolID: "other", Resource: "10.44.0.10"},
		{LeaseID: "l2", Identity: "4:b:eth0", PoolID: "lab-v4", Resource: "10.99.0.10"},
	}
	result, err := PlanSplit(plan, bindings)
	if err != nil {
		t.Fatal(err)
	}
	if result.Blocking != 2 {
		t.Fatalf("result=%#v", result)
	}
}

func splitSourceConfig() Config {
	return Config{Generation: 1, Pools: []PoolConfig{
		{ID: "lab-v4", Family: IPv4, Subnet: "10.44.0.0/24", Start: "10.44.0.10", End: "10.44.0.200", RelayCircuit: "rack-7", DefaultLease: 3600, MinimumLease: 60, MaximumLease: 86400},
		{ID: "untouched", Family: IPv4, Subnet: "10.55.0.0/24", Start: "10.55.0.10", End: "10.55.0.20", DefaultLease: 1800, MinimumLease: 60, MaximumLease: 43200},
	}}
}

func TestSplitConfigDropsSourceAndKeepsLegacyWhenGrandfathering(t *testing.T) {
	from := splitSourceConfig()
	plan := splitPlanForTest()
	plan.RetainUnmapped = true
	bindings := []SplitBinding{{LeaseID: "lx", Identity: "4:x:eth0", PoolID: "lab-v4", Resource: "10.44.0.201"}}
	result, err := PlanSplit(plan, bindings)
	if err != nil {
		t.Fatal(err)
	}
	next, err := SplitConfig(from, plan, result)
	if err != nil {
		t.Fatal(err)
	}
	if next.Generation != 2 || len(next.Pools) != 4 {
		t.Fatalf("next=%#v", next)
	}
	byID := map[string]PoolConfig{}
	for _, p := range next.Pools {
		byID[p.ID] = p
	}
	legacy := byID["lab-v4"]
	if !legacy.LegacyOnly {
		t.Fatal("source pool must be legacy-only when grandfathering")
	}
	if legacy.Start != "10.44.0.10" || legacy.RelayCircuit != "rack-7" {
		t.Fatalf("legacy pool lost range/policy: %#v", legacy)
	}
	if byID["lab-v4-a"].LegacyOnly || byID["lab-v4-b"].LegacyOnly {
		t.Fatal("new halves must be allocatable")
	}
	if _, ok := byID["untouched"]; !ok {
		t.Fatal("unrelated pool was dropped")
	}
}

func TestSplitConfigDropsSourceWithoutGrandfathering(t *testing.T) {
	from := splitSourceConfig()
	plan := splitPlanForTest()
	result, err := PlanSplit(plan, []SplitBinding{{LeaseID: "l1", Identity: "4:a:eth0", PoolID: "lab-v4", Resource: "10.44.0.10"}})
	if err != nil {
		t.Fatal(err)
	}
	next, err := SplitConfig(from, plan, result)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range next.Pools {
		if p.ID == "lab-v4" {
			t.Fatal("source pool should be removed when nothing is grandfathered")
		}
	}
}

func TestLegacyOnlyPoolIsNotAllocatable(t *testing.T) {
	cfg := splitSourceConfig()
	cfg.Generation = 2
	cfg.Pools[0].LegacyOnly = true
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if m.Allocatable("lab-v4") {
		t.Fatal("legacy pool reports allocatable")
	}
	if !m.Allocatable("untouched") {
		t.Fatal("ordinary pool must be allocatable")
	}
	if _, err := m.Candidate("lab-v4", "4:new:eth0", ""); err == nil {
		t.Fatal("Candidate allocated from a legacy-only pool")
	}
	// Default selection must skip the legacy pool and pick the other one.
	got, err := m.Default(IPv4)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != "untouched" {
		t.Fatalf("default selected legacy pool: %s", got.ID)
	}
	// Relay link selection skips legacy pools too.
	if _, err := m.SelectByLink(netip.MustParseAddr("10.44.0.5"), "rack-7", "", IPv4); err == nil {
		t.Fatal("relay selection returned a legacy-only pool")
	}
	// Renewal support remains: an existing grandfathered claim is owned and
	// releasable even though the pool is legacy.
	if err := m.Claim("lab-v4", "10.44.0.50", "lease-old"); err != nil {
		t.Fatal(err)
	}
	if owner, ok := m.Owner("lab-v4", "10.44.0.50"); !ok || owner != "lease-old" {
		t.Fatal("grandfathered claim not retained")
	}
}
