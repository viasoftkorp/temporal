package failpoint_test

import (
	"testing"

	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
)

type scopeSuite struct {
	parallelsuite.Suite[*scopeSuite]
}

func TestScopeSuite(t *testing.T) {
	parallelsuite.Run(t, &scopeSuite{})
}

type tenantID string

func (s *scopeSuite) TestDimensionValuesAreComparedAsStrings() {
	tenant := failpoint.NewDimension("scope.tenant")
	registry := failpoint.NewRegistry()
	registry.Set(failpoint.New(testSwitch).On(), tenant.Matches(tenantID("a")))

	for _, tc := range []struct {
		name  string
		value failpoint.ScopeValue
		want  bool
	}{
		{
			name:  "a string",
			value: tenant.Is("a"),
			want:  true,
		},
		{
			name:  "a string-based type",
			value: tenant.Is(tenantID("a")),
			want:  true,
		},
		{
			name:  "another value",
			value: tenant.Is(tenantID("b")),
			want:  false,
		},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, testSwitch.Trip(registry, tc.value))
		})
	}
}

func (s *scopeSuite) TestDerive() {
	regionByTenant := failpoint.Deriver{From: tenant, To: region, Lookup: func(from string) (string, bool) {
		if from == "t1" {
			return "r1", true
		}
		return "", false
	}}

	for _, tc := range []struct {
		name  string
		scope failpoint.Scope
		want  failpoint.Scope
	}{
		{
			name:  "adds the pair of To",
			scope: failpoint.Scope{tenant.Is("t1")},
			want:  failpoint.Scope{tenant.Is("t1"), region.Is("r1")},
		},
		{
			name:  "keeps a pair of To that the scope has",
			scope: failpoint.Scope{tenant.Is("t1"), region.Is("r2")},
			want:  failpoint.Scope{tenant.Is("t1"), region.Is("r2")},
		},
		{
			name:  "keeps a scope without From",
			scope: failpoint.Scope{region.Is("r2")},
			want:  failpoint.Scope{region.Is("r2")},
		},
		{
			name:  "keeps a scope that Lookup has no value for",
			scope: failpoint.Scope{tenant.Is("t2")},
			want:  failpoint.Scope{tenant.Is("t2")},
		},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, regionByTenant.Derive(tc.scope))
		})
	}
}

func (s *scopeSuite) TestZeroDimensionMatchesAnyScope() {
	s.Equal(failpoint.AnyScope, (failpoint.Dimension{}).Matches("x"))
}

func (s *scopeSuite) TestMatcherAnd() {
	both := tenant.Matches("t1").And(region.Matches("eu"))

	s.Run("any scope is the identity", func(s *scopeSuite) {
		s.Equal(tenant.Matches("t1"), failpoint.AnyScope.And(tenant.Matches("t1")))
		s.Equal(tenant.Matches("t1"), tenant.Matches("t1").And(failpoint.AnyScope))
		s.Equal(failpoint.AnyScope, failpoint.AnyScope.And(failpoint.AnyScope))
	})

	s.Run("the order of the operands does not matter", func(s *scopeSuite) {
		s.Equal(both, region.Matches("eu").And(tenant.Matches("t1")))
	})

	s.Run("both pairs of the right operand are included", func(s *scopeSuite) {
		byZone := zone.Matches("z1")
		byCluster := failpoint.NewDimension("cluster").Matches("c1")
		//nolint:testifylint // Registration identity uses Go equality.
		s.True(both.And(byZone.And(byCluster)) == both.And(byZone).And(byCluster))
	})

	s.Run("a dimension twice panics", func(s *scopeSuite) {
		s.Panics(func() { tenant.Matches("t1").And(tenant.Matches("t2")) })
		s.Panics(func() { tenant.Matches("t1").And(tenant.Matches("t1")) })
	})

	s.Run("more than four pairs panics", func(s *scopeSuite) {
		four := tenant.Matches("a").And(region.Matches("a")).And(zone.Matches("a")).And(failpoint.NewDimension("scope.d").Matches("a"))
		s.Panics(func() { four.And(failpoint.NewDimension("scope.e").Matches("a")) })
	})
}

func (s *scopeSuite) TestMatcherString() {
	for _, tc := range []struct {
		name    string
		matcher failpoint.Matcher
		want    string
	}{
		{name: "any scope", matcher: failpoint.AnyScope, want: "any scope"},
		{name: "one pair", matcher: tenant.Matches("t1"), want: "tenant=t1"},
		{name: "two pairs", matcher: tenant.Matches("t1").And(region.Matches("eu")), want: "region=eu and tenant=t1"},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, tc.matcher.String())
		})
	}
}
