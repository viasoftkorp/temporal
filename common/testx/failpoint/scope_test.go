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
