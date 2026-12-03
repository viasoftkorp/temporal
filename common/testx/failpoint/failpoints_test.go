package failpoint_test

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type failpointSuite struct {
	parallelsuite.Suite[*failpointSuite]
}

func TestFailpointSuite(t *testing.T) {
	parallelsuite.Run(t, &failpointSuite{})
}

func (s *failpointSuite) TestOnAndDisable() {
	fp := failpoint.New(testSwitch)
	s.Equal(failpoint.State{Key: testSwitch, Action: failpoint.ActionNone}, fp.State())

	s.Same(fp, fp.On(), "On returns the failpoint, so it chains")
	s.Equal(failpoint.State{Key: testSwitch, Action: failpoint.ActionOn}, fp.State())

	fp.Disable()
	s.Equal(failpoint.State{Key: testSwitch, Action: failpoint.ActionNone}, fp.State())
}

func (s *failpointSuite) TestTotalFires() {
	registry := failpoint.NewRegistry()
	fp := failpoint.New(testSwitch)
	registry.Set(fp, failpoint.AnyScope)

	s.False(testSwitch.Trip(registry), "a switch that is off does not trip")
	s.Zero(fp.TotalFires())

	fp.On()
	s.True(testSwitch.Trip(registry))
	s.True(testSwitch.Trip(registry))
	s.EqualValues(2, fp.TotalFires())

	fp.Disable()
	s.False(testSwitch.Trip(registry), "a switch that was disabled does not trip")
	s.EqualValues(2, fp.TotalFires(), "disabling keeps the count")
}

func (s *failpointSuite) TestTrip() {
	for _, tc := range []struct {
		name       string
		registered []failpoint.Matcher
		scope      failpoint.Scope
		want       bool
	}{
		{
			name: "not registered",
		},
		{
			name:       "registered for any scope",
			registered: []failpoint.Matcher{failpoint.AnyScope},
			want:       true,
		},
		{
			name:       "matching dimension",
			registered: []failpoint.Matcher{tenant.Matches("t1")},
			scope:      failpoint.Scope{tenant.Is("t1")},
			want:       true,
		},
		{
			name:       "any scope applies to a scope that nothing matches",
			registered: []failpoint.Matcher{failpoint.AnyScope, tenant.Matches("t1")},
			scope:      failpoint.Scope{tenant.Is("t2")},
			want:       true,
		},
		{
			name:       "the value of the dimension differs",
			registered: []failpoint.Matcher{tenant.Matches("t1")},
			scope:      failpoint.Scope{tenant.Is("t2")},
		},
		{
			name:       "another dimension with the same value",
			registered: []failpoint.Matcher{tenant.Matches("x")},
			scope:      failpoint.Scope{region.Is("x")},
		},
		{
			name:       "a call without scope does not see scoped failpoints",
			registered: []failpoint.Matcher{tenant.Matches("t1")},
		},
		{
			name:       "the matcher matches one of several pairs",
			registered: []failpoint.Matcher{region.Matches("eu")},
			scope:      failpoint.Scope{tenant.Is("t1"), region.Is("eu")},
			want:       true,
		},
	} {
		s.Run(tc.name, func(s *failpointSuite) {
			registry := failpoint.NewRegistry()
			for _, matcher := range tc.registered {
				registry.Set(failpoint.New(testSwitch).On(), matcher)
			}
			s.Equal(tc.want, testSwitch.Trip(registry, tc.scope...))
		})
	}

	s.Run("a matching failpoint takes precedence even if it is off", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		registry.Set(failpoint.New(testSwitch).On(), failpoint.AnyScope)
		registry.Set(failpoint.New(testSwitch), tenant.Matches("t1"))

		s.False(testSwitch.Trip(registry, tenant.Is("t1")))
		s.True(testSwitch.Trip(registry, tenant.Is("t2")))
	})

	s.Run("ignores the failpoints of other keys", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		registry.Set(failpoint.New(failpoint.UndeclaredSwitch("test.other")).On(), failpoint.AnyScope)

		s.False(testSwitch.Trip(registry))
	})

	s.Run("nil registry", func(s *failpointSuite) {
		s.False(testSwitch.Trip(nil))
	})
}

func (s *failpointSuite) TestTripWithScopeDerivers() {
	s.Run("derives a pair for the scope of a failpoint", func(s *failpointSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionDeriver(&calls))
		registry.Set(failpoint.New(deriveSwitch).On(), region.Matches("r1"))

		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))
		s.False(deriveSwitch.Trip(registry, tenant.Is("t2")))
		s.EqualValues(2, calls.Load())
	})

	s.Run("skips derivation when no registration needs a missing pair", func(s *failpointSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionDeriver(&calls))

		deriveSwitch.Trip(registry, tenant.Is("t1"))
		registry.Set(failpoint.New(deriveSwitch).On(), failpoint.AnyScope)
		deriveSwitch.Trip(registry, tenant.Is("t1"))
		s.Zero(calls.Load(), "nothing has a matcher")

		other := failpoint.New(deriveSwitch)
		registry.Set(other, tenant.Matches("t1"))
		s.True(deriveSwitch.Trip(registry, tenant.Is("t2")), "falls back to the failpoint without a matcher")
		s.Zero(calls.Load(), "the scope has a tenant, so the tenant matcher needs no derivation")
	})

	s.Run("lets a Lookup register failpoints", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		registry.Set(failpoint.New(deriveSwitch).On(), region.Matches("r1"))
		// A Lookup that ran under the lock of the registry would deadlock on the write.
		registry.AddScopeDerivers(failpoint.Deriver{From: tenant, To: region, Lookup: func(string) (string, bool) {
			registry.Set(failpoint.New(testSwitch), failpoint.AnyScope)
			return "r1", true
		}})
		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))
	})

	s.Run("feeds the pair of one deriver to the next", func(s *failpointSuite) {
		zoneByRegion := failpoint.Deriver{From: region, To: zone, Lookup: func(string) (string, bool) { return "z1", true }}
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionDeriver(new(atomic.Int32)), zoneByRegion)
		registry.Set(failpoint.New(deriveSwitch).On(), zone.Matches("z1"))

		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))
	})

	rule := failpoint.Rule{Key: "derive.*", Scope: region.Matches("r1"), ActivationProbability: 1, Probability: 0.5}

	s.Run("derives a pair for the scope of a rule", func(s *failpointSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))
		s.Equal("00000000", sequence(registry, deriveSwitch, 8, tenant.Is("t1")), "without a deriver the rule doesn't match")

		registry.AddScopeDerivers(regionDeriver(&calls))
		s.Contains(sequence(registry, deriveSwitch, 8, tenant.Is("t1")), "1")
		s.EqualValues(8, calls.Load())
	})

	s.Run("counts rule executions in the scope the call site reported", func(s *failpointSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionDeriver(&calls))
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))

		reference := failpoint.NewRegistry()
		s.NoError(reference.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{rule}}))
		want := sequence(reference, deriveSwitch, 8, region.Is("r1"))

		// One call site knows the region, the other derives it. They don't share a counter, so
		// each sees the sequence of a first execution, whatever order they run in.
		s.Equal(want, sequence(registry, deriveSwitch, 8, tenant.Is("t1")))
		s.Equal(want, sequence(registry, deriveSwitch, 8, tenant.Is("t1"), region.Is("r1")))
		s.EqualValues(8, calls.Load(), "a call site that has the dimension isn't derived")
	})

	s.Run("skips derivation when an earlier rule decides", func(s *failpointSuite) {
		var calls atomic.Int32
		registry := failpoint.NewRegistry()
		registry.AddScopeDerivers(regionDeriver(&calls))
		s.NoError(registry.SetRules(failpoint.RuleSet{Seed: 1, Rules: []failpoint.Rule{
			{Key: "derive.*", Scope: tenant.Matches("t1"), ActivationProbability: 1, Probability: 1},
			rule,
		}}))
		s.Equal("1111", sequence(registry, deriveSwitch, 4, tenant.Is("t1")))
		s.Zero(calls.Load())
	})
}

func (s *failpointSuite) TestAddScopeDerivers() {
	s.Run("removal takes out only the derivers of its call", func(s *failpointSuite) {
		var first, second atomic.Int32
		registry := failpoint.NewRegistry()
		registry.Set(failpoint.New(deriveSwitch).On(), region.Matches("r1"))
		removeFirst := registry.AddScopeDerivers(regionDeriver(&first))
		removeSecond := registry.AddScopeDerivers(countingDeriver(zone, "z1", &second))

		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")))
		s.EqualValues(1, first.Load())
		s.EqualValues(1, second.Load())

		removeSecond()
		s.True(deriveSwitch.Trip(registry, tenant.Is("t1")), "the other deriver stays")
		s.EqualValues(2, first.Load())
		s.EqualValues(1, second.Load())

		removeFirst()
		s.False(deriveSwitch.Trip(registry, tenant.Is("t1")))
		s.EqualValues(2, first.Load())
	})

	s.Run("removing again does nothing", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		remove := registry.AddScopeDerivers(regionDeriver(new(atomic.Int32)))
		remove()
		s.NotPanics(remove)
	})

	s.Run("panics when a deriver adds the pair that an earlier one reads", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		lookup := func(string) (string, bool) { return "", false }
		regionToZone := failpoint.Deriver{From: region, To: zone, Lookup: lookup}
		tenantToRegion := failpoint.Deriver{From: tenant, To: region, Lookup: lookup}
		regionToTenant := failpoint.Deriver{From: region, To: tenant, Lookup: lookup}

		s.NotPanics(func() { registry.AddScopeDerivers(tenantToRegion, regionToZone) })
		s.Panics(func() { registry.AddScopeDerivers(regionToZone, tenantToRegion) })
		s.NotPanics(func() { registry.AddScopeDerivers(tenantToRegion, regionToTenant) }, "each other's reverse")
	})

	s.Run("panics for an invalid deriver", func(s *failpointSuite) {
		registry := failpoint.NewRegistry()
		lookup := func(string) (string, bool) { return "", false }
		s.Panics(func() { registry.AddScopeDerivers(failpoint.Deriver{From: tenant, To: region}) }, "no Lookup")
		s.Panics(func() { registry.AddScopeDerivers(failpoint.Deriver{From: tenant, To: tenant, Lookup: lookup}) }, "same dimension")
		s.Panics(func() { registry.AddScopeDerivers(failpoint.Deriver{To: region, Lookup: lookup}) }, "no From")
	})
}

func (s *failpointSuite) TestNewDimensionPanicsOnEmptyName() {
	s.Panics(func() { failpoint.NewDimension("") })
}

func (s *failpointSuite) TestRecordMisses() {
	registerFor := func(record bool) (*failpoint.Registry, *failpoint.SwitchFailpoint) {
		registry := failpoint.NewRegistry()
		fp := failpoint.New(testSwitch).On()
		if record {
			fp.RecordMisses()
		}
		registry.Set(fp, tenant.Matches("t1"))
		return registry, fp
	}
	missed := func(fp *failpoint.SwitchFailpoint) []string {
		scopes, _ := fp.MissedScopes()
		return scopes
	}

	s.Run("remembers the scopes that no registration applies to, once each, in order", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for _, id := range []string{"t2", "t3", "t2"} {
			s.False(testSwitch.Trip(registry, tenant.Is(id)))
		}
		s.False(testSwitch.Trip(registry))
		scopes, truncated := fp.MissedScopes()
		s.Equal([]string{"tenant=t2", "tenant=t3", "no scope"}, scopes)
		s.False(truncated)
	})

	s.Run("an execution that a registration applies to is not a miss", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		s.True(testSwitch.Trip(registry, tenant.Is("t1")))
		s.Empty(missed(fp))
	})

	s.Run("a registration without a matcher applies to every scope", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		registry.Set(failpoint.New(testSwitch).On(), failpoint.AnyScope)
		s.True(testSwitch.Trip(registry, tenant.Is("t2")))
		s.Empty(missed(fp))
	})

	s.Run("keeps at most 8 scopes", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for i := range 20 {
			testSwitch.Trip(registry, tenant.Is(fmt.Sprintf("other-%d", i)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.Equal("tenant=other-0", got[0])
		s.Equal("tenant=other-7", got[7])
		s.True(truncated, "more distinct scopes than it keeps")
	})

	s.Run("is not truncated at exactly 8 distinct scopes", func(s *failpointSuite) {
		registry, fp := registerFor(true)
		for i := range 16 {
			testSwitch.Trip(registry, tenant.Is(fmt.Sprintf("other-%d", i%8)))
		}
		got, truncated := fp.MissedScopes()
		s.Len(got, 8)
		s.False(truncated)
	})

	s.Run("records nothing unless asked", func(s *failpointSuite) {
		registry, fp := registerFor(false)
		s.False(testSwitch.Trip(registry, tenant.Is("t2")))
		s.Empty(missed(fp))
	})
}

// Not in failpointSuite because testing.AllocsPerRun cannot run in parallel with other tests.
//
//nolint:parallelsuitelint // testing.AllocsPerRun requires a sequential test.
func TestTripWithoutMatchDoesNotAllocate(t *testing.T) {
	other := failpoint.New(failpoint.UndeclaredSwitch("test.other")).On()
	populated := failpoint.NewRegistry()
	populated.Set(other, failpoint.AnyScope)

	for _, tc := range []struct {
		name     string
		registry *failpoint.Registry
	}{
		{name: "nil registry", registry: nil},
		{name: "empty registry", registry: failpoint.NewRegistry()},
		{name: "only other keys registered", registry: populated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(100, func() {
				_ = testSwitch.Trip(tc.registry, tenant.Is("t1"), region.Is("eu"))
			})
			require.Zero(t, allocs)
		})
	}
}
