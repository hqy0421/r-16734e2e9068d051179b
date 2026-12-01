package migration

import (
	"testing"

	"leasecanvas/internal/pools"
)

func mustManager(t *testing.T) *pools.Manager {
	t.Helper()
	m, err := pools.NewManager(pools.Config{Generation: 2, Pools: []pools.PoolConfig{
		{ID: poolA, Family: pools.IPv4, Subnet: subnet, Start: "10.44.0.10", End: "10.44.0.100", DefaultLease: 3600, MinimumLease: 60, MaximumLease: 86400},
		{ID: poolB, Family: pools.IPv4, Subnet: subnet, Start: "10.44.0.101", End: "10.44.0.200", RelayCircuit: "rack-7", DefaultLease: 3600, MinimumLease: 60, MaximumLease: 86400},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}
