package failpointscope_test

import (
	"errors"
	"testing"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/parallelsuite"
	"go.uber.org/mock/gomock"
)

type scopeSuite struct {
	parallelsuite.Suite[*scopeSuite]
}

func TestScopeSuite(t *testing.T) {
	parallelsuite.Run(t, &scopeSuite{})
}

// deriveAll applies the derivers in order, as the registry does.
func deriveAll(derivers []failpoint.Deriver) func(failpoint.Scope) failpoint.Scope {
	return func(scope failpoint.Scope) failpoint.Scope {
		for _, d := range derivers {
			scope = d.Derive(scope)
		}
		return scope
	}
}

func (s *scopeSuite) TestScope() {
	for _, tc := range []struct {
		name string
		id   namespace.ID
		ns   namespace.Name
		want failpoint.Scope
	}{
		{name: "both", id: "id-1", ns: "ns-1", want: failpoint.Scope{
			failpointscope.NamespaceID.Is("id-1"), failpointscope.Namespace.Is("ns-1")}},
		{name: "ID only", id: "id-1", want: failpoint.Scope{failpointscope.NamespaceID.Is("id-1")}},
		{name: "name only", ns: "ns-1", want: failpoint.Scope{failpointscope.Namespace.Is("ns-1")}},
		{name: "neither", want: failpoint.Scope{}},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, failpointscope.Scope(tc.id, tc.ns))
		})
	}
}

func (s *scopeSuite) TestNamespaceDerivers() {
	known := namespace.NewLocalNamespaceForTest(&persistencespb.NamespaceInfo{Id: "id-1", Name: "ns-1"}, nil, "")
	// A lookup that reads through would cache a namespace that doesn't exist yet as missing, and
	// the mock fails on a call with other options.
	inMemory := namespace.GetNamespaceOptions{DisableReadthrough: true}
	registry := namespace.NewMockRegistry(gomock.NewController(s.T()))
	registry.EXPECT().GetNamespaceByIDWithOptions(namespace.ID("id-1"), inMemory).Return(known, nil).AnyTimes()
	registry.EXPECT().GetNamespaceWithOptions(namespace.Name("ns-1"), inMemory).Return(known, nil).AnyTimes()
	registry.EXPECT().GetNamespaceByIDWithOptions(namespace.ID("id-2"), inMemory).Return(nil, errors.New("not found")).AnyTimes()
	registry.EXPECT().GetNamespaceWithOptions(namespace.Name("ns-2"), inMemory).Return(nil, errors.New("not found")).AnyTimes()
	derive := deriveAll(failpointscope.NamespaceDerivers(registry))

	for _, tc := range []struct {
		name string
		in   failpoint.Scope
		want failpoint.Scope
	}{
		{
			name: "adds the name to an ID",
			in:   failpoint.Scope{failpointscope.NamespaceID.Is("id-1")},
			want: failpoint.Scope{failpointscope.NamespaceID.Is("id-1"), failpointscope.Namespace.Is("ns-1")},
		},
		{
			name: "adds the ID to a name",
			in:   failpoint.Scope{failpointscope.Namespace.Is("ns-1")},
			want: failpoint.Scope{failpointscope.Namespace.Is("ns-1"), failpointscope.NamespaceID.Is("id-1")},
		},
		{
			name: "keeps an ID that is not in memory",
			in:   failpoint.Scope{failpointscope.NamespaceID.Is("id-2")},
			want: failpoint.Scope{failpointscope.NamespaceID.Is("id-2")},
		},
		{
			name: "keeps a name that is not in memory",
			in:   failpoint.Scope{failpointscope.Namespace.Is("ns-2")},
			want: failpoint.Scope{failpointscope.Namespace.Is("ns-2")},
		},
	} {
		s.Run(tc.name, func(s *scopeSuite) {
			s.Equal(tc.want, derive(tc.in))
		})
	}
}
