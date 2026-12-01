package pools

import (
	"fmt"
	"net/netip"
	"sort"
	"strings"
)

// SplitPlan describes how one IPv4 pool is divided into two smaller pools in a
// new generation. OldGeneration/OldPoolID name the pool being retired; the two
// target ranges must be non-overlapping and live inside TargetSubnet. Both
// halves become allocatable pools of the new boundary.
type SplitPlan struct {
	OldGeneration uint64     `json:"old_generation"`
	NewGeneration uint64     `json:"new_generation"`
	OldPoolID     string     `json:"old_pool_id"`
	TargetSubnet  string     `json:"target_subnet"`
	Low           RangeBound `json:"low"`
	High          RangeBound `json:"high"`
	// RetainUnmapped decides the fate of an occupying lease whose address
	// falls in neither half. When true it is grandfathered in the retired
	// (legacy-only) pool until expiry; when false such a lease blocks
	// publication and must be released or expire first.
	RetainUnmapped bool `json:"retain_unmapped,omitempty"`
}

// RangeBound is one half of a split. The two halves are the allocatable
// boundary of the new generation. A half without a selector becomes a default
// pool; at most one half may be default so the new topology stays unambiguous.
type RangeBound struct {
	PoolID       string `json:"pool_id"`
	Start        string `json:"start"`
	End          string `json:"end"`
	RelayCircuit string `json:"relay_circuit,omitempty"`
	RelayRemote  string `json:"relay_remote,omitempty"`
}

// SplitBinding is a single occupying lease presented to the split planner.
type SplitBinding struct {
	LeaseID  string `json:"lease_id"`
	Identity string `json:"identity"`
	PoolID   string `json:"pool_id"`
	Resource string `json:"resource"`
}

// SplitItem is the per-lease decision. Keep moves a lease into one of the new
// pools (address unchanged); Grandfather retains it in the retired legacy-only
// pool until it expires; Reject blocks publication.
type SplitItem struct {
	SplitBinding
	Action         BindingAction `json:"action"`
	TargetPool     string        `json:"target_pool,omitempty"`
	TargetResource string        `json:"target_resource,omitempty"`
	Reason         string        `json:"reason"`
}

// SplitResult is the full, deterministic migration decision for one split.
type SplitResult struct {
	Plan     SplitPlan   `json:"plan"`
	Items    []SplitItem `json:"items"`
	Blocking int         `json:"blocking"`
	Retained int         `json:"retained"`
}

func (p SplitPlan) validate() (subnet netip.Prefix, low, lowEnd, highStart, highEnd netip.Addr, err error) {
	if p.OldPoolID == "" {
		err = fmt.Errorf("pools: split requires old pool id")
		return
	}
	if p.NewGeneration <= p.OldGeneration {
		err = fmt.Errorf("pools: split new generation %d must exceed %d", p.NewGeneration, p.OldGeneration)
		return
	}
	if p.Low.PoolID == "" || p.High.PoolID == "" {
		err = fmt.Errorf("pools: split halves require pool ids")
		return
	}
	if p.Low.PoolID == p.High.PoolID || p.Low.PoolID == p.OldPoolID || p.High.PoolID == p.OldPoolID {
		err = fmt.Errorf("pools: split pool ids must be distinct from each other and the source pool")
		return
	}
	subnet, err = netip.ParsePrefix(p.TargetSubnet)
	if err != nil {
		err = fmt.Errorf("pools: split subnet: %w", err)
		return
	}
	subnet = subnet.Masked()
	if !subnet.Addr().Is4() {
		err = fmt.Errorf("pools: split target must be ipv4")
		return
	}
	low, err = netip.ParseAddr(p.Low.Start)
	if err != nil {
		err = fmt.Errorf("pools: split low start: %w", err)
		return
	}
	lowEnd, err = netip.ParseAddr(p.Low.End)
	if err != nil {
		err = fmt.Errorf("pools: split low end: %w", err)
		return
	}
	highStart, err = netip.ParseAddr(p.High.Start)
	if err != nil {
		err = fmt.Errorf("pools: split high start: %w", err)
		return
	}
	highEnd, err = netip.ParseAddr(p.High.End)
	if err != nil {
		err = fmt.Errorf("pools: split high end: %w", err)
		return
	}
	type rangeCheck struct {
		label string
		start netip.Addr
		end   netip.Addr
	}
	for _, rc := range []rangeCheck{{"low", low, lowEnd}, {"high", highStart, highEnd}} {
		if !subnet.Contains(rc.start) || !subnet.Contains(rc.end) || rc.start.Compare(rc.end) > 0 {
			err = fmt.Errorf("pools: split %s range is outside subnet or reversed", rc.label)
			return
		}
	}
	// The two halves must not overlap: every address has exactly one owner.
	if highStart.Compare(lowEnd) <= 0 {
		err = fmt.Errorf("pools: split halves overlap: high start %s is not after low end %s", highStart, lowEnd)
		return
	}
	defaults := 0
	for _, half := range []RangeBound{p.Low, p.High} {
		if half.RelayCircuit == "" && half.RelayRemote == "" {
			defaults++
		}
	}
	if defaults != 1 {
		err = fmt.Errorf("pools: split needs exactly one default half (no relay selector), got %d", defaults)
		return
	}
	return subnet, low, lowEnd, highStart, highEnd, nil
}

// PlanSplit decides the fate of every occupying lease when OldPoolID is divided
// into the two ranges named by plan. It never mutates state: publishing is the
// executor's job. A non-zero Blocking count means the new generation must not
// be published until the listed bindings expire or are released.
func PlanSplit(plan SplitPlan, bindings []SplitBinding) (SplitResult, error) {
	subnet, low, lowEnd, highStart, highEnd, err := plan.validate()
	if err != nil {
		return SplitResult{}, err
	}

	// Global uniqueness: the same resource may be presented only once among
	// occupying bindings. The lease store enforces this at run time; the
	// planner rejects it explicitly so a bad snapshot cannot publish.
	seenResource := map[string]string{}
	ordered := append([]SplitBinding(nil), bindings...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].LeaseID < ordered[j].LeaseID })

	result := SplitResult{Plan: plan}
	for _, b := range ordered {
		item := SplitItem{SplitBinding: b}
		if b.PoolID != plan.OldPoolID {
			item.Action = Reject
			item.Reason = fmt.Sprintf("binding belongs to pool %s, split source is %s", b.PoolID, plan.OldPoolID)
			result.Blocking++
			result.Items = append(result.Items, item)
			continue
		}
		addr, err := netip.ParseAddr(b.Resource)
		if err != nil {
			item.Action = Reject
			item.Reason = "binding resource is not an ipv4 address: " + err.Error()
			result.Blocking++
			result.Items = append(result.Items, item)
			continue
		}
		if !subnet.Contains(addr) {
			item.Action = Reject
			item.Reason = "resource " + b.Resource + " is outside split subnet " + subnet.String()
			result.Blocking++
			result.Items = append(result.Items, item)
			continue
		}
		if owner, dup := seenResource[b.Resource]; dup {
			item.Action = Reject
			item.Reason = "resource " + b.Resource + " already mapped for lease " + owner
			result.Blocking++
			result.Items = append(result.Items, item)
			continue
		}
		seenResource[b.Resource] = b.LeaseID

		switch {
		case addr.Compare(low) >= 0 && addr.Compare(lowEnd) <= 0:
			item.Action = Keep
			item.TargetPool = plan.Low.PoolID
			item.TargetResource = b.Resource
			item.Reason = "resource remains valid in low pool"
		case addr.Compare(highStart) >= 0 && addr.Compare(highEnd) <= 0:
			item.Action = Keep
			item.TargetPool = plan.High.PoolID
			item.TargetResource = b.Resource
			item.Reason = "resource remains valid in high pool"
		default:
			// Address sits in a gap the new boundary does not allocate.
			if plan.RetainUnmapped {
				item.Action = Grandfather
				item.TargetPool = plan.OldPoolID
				item.TargetResource = b.Resource
				item.Reason = "no new half contains resource; retained in legacy pool until expiry"
				result.Retained++
			} else {
				item.Action = Reject
				item.Reason = "resource " + b.Resource + " is in no target range; release/expire it or enable retain_unmapped"
				result.Blocking++
			}
		}
		result.Items = append(result.Items, item)
	}
	return result, nil
}

// SplitConfig builds the new-generation pool configuration. Unrelated pools
// are carried forward. The source pool is retained (legacy-only, full original
// range) only when at least one binding is grandfathered, so the service can
// rebuild its claims and renew it until expiry; otherwise it is dropped.
func SplitConfig(from Config, plan SplitPlan, result SplitResult) (Config, error) {
	if result.Blocking != 0 {
		return Config{}, fmt.Errorf("pools: cannot build config for split with %d blocking item(s)", result.Blocking)
	}
	oldPool, ok := poolByID(from, plan.OldPoolID)
	if !ok {
		return Config{}, fmt.Errorf("pools: source pool %s absent from generation %d", plan.OldPoolID, from.Generation)
	}
	if oldPool.Family != IPv4 {
		return Config{}, fmt.Errorf("pools: split source %s is not ipv4", plan.OldPoolID)
	}
	retainLegacy := result.Retained > 0
	next := Config{Generation: plan.NewGeneration}
	for _, raw := range from.Pools {
		if raw.ID != plan.OldPoolID {
			next.Pools = append(next.Pools, raw)
			continue
		}
		if retainLegacy {
			cp := raw
			cp.LegacyOnly = true
			next.Pools = append(next.Pools, cp)
		}
	}
	next.Pools = append(next.Pools,
		splitPoolConfig(oldPool, plan.Low),
		splitPoolConfig(oldPool, plan.High),
	)
	return next, nil
}

func poolByID(cfg Config, id string) (PoolConfig, bool) {
	for _, p := range cfg.Pools {
		if p.ID == id {
			return p, true
		}
	}
	return PoolConfig{}, false
}

func splitPoolConfig(template PoolConfig, bound RangeBound) PoolConfig {
	p := PoolConfig{
		ID:           bound.PoolID,
		Family:       IPv4,
		Subnet:       template.Subnet,
		Start:        bound.Start,
		End:          bound.End,
		DefaultLease: template.DefaultLease,
		MinimumLease: template.MinimumLease,
		MaximumLease: template.MaximumLease,
		Reservations: template.Reservations,
	}
	// The split halves declare their own selectors. A half with an empty
	// selector is the single default; otherwise it is relay-scoped.
	if bound.RelayCircuit != "" || bound.RelayRemote != "" {
		p.RelayCircuit = bound.RelayCircuit
		p.RelayRemote = bound.RelayRemote
	}
	return p
}

// AssertSplitOwnership verifies that no target address in the new generation
// has two owners across the migrated claims. It is the executor's last guard
// before publishing.
func AssertSplitOwnership(items []SplitItem) error {
	owner := map[string]string{}
	var conflicts []string
	for _, item := range items {
		if item.Action != Keep && item.Action != Move && item.Action != Grandfather {
			continue
		}
		key := item.TargetPool + "|" + item.TargetResource
		if prior, ok := owner[key]; ok && prior != item.LeaseID {
			conflicts = append(conflicts, fmt.Sprintf("%s owned by %s and %s", key, prior, item.LeaseID))
			continue
		}
		owner[key] = item.LeaseID
	}
	sort.Strings(conflicts)
	if len(conflicts) != 0 {
		return fmt.Errorf("pools: split violates single ownership: %s", strings.Join(conflicts, "; "))
	}
	return nil
}
