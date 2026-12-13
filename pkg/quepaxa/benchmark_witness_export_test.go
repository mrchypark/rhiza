package quepaxa

import "testing"

// Only the test binary can inspect the internal certificate representation.
func (c *Core) BenchmarkCertifiedDecision(value DecidedValue) (Decision, error) {
	return c.certifiedDecision(value)
}

func NewBenchmarkWitnessFixture(t *testing.T) *Core {
	cores, _ := newTestCluster(t)
	return cores["n1"]
}
