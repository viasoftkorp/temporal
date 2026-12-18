package failpointlint

import (
	"go/types"
	"testing"

	"go.temporal.io/testx/parallelsuite"
	"golang.org/x/tools/go/analysis/analysistest"
	"golang.org/x/tools/go/packages"
)

type analyzerSuite struct {
	parallelsuite.Suite[*analyzerSuite]
}

func TestAnalyzer(t *testing.T) {
	parallelsuite.Run(t, &analyzerSuite{})
}

func (s *analyzerSuite) TestFixtures() {
	for _, pkg := range []string{
		"a",
		"testonlyargs",
		// The failpoint package itself is exempt.
		"go.temporal.io/testx/failpoint",
		"go.temporal.io/testx/failpoint/inner",
	} {
		s.Run(pkg, func(s *analyzerSuite) {
			analysistest.Run(s.T(), analysistest.TestData(), New(), pkg)
		})
	}
}

func (s *analyzerSuite) TestGuardedMethodNames() {
	// Reflection does not expose generic methods such as Wrap.
	pkgs, err := packages.Load(&packages.Config{Mode: packages.NeedTypes, Context: s.Context()}, testOnlyFailpointPath)
	s.NoError(err)
	s.Len(pkgs, 1)
	s.Empty(pkgs[0].Errors)
	scope := pkgs[0].Types.Scope()
	methods := make(map[string]bool)
	for _, name := range []string{"FaultKey", "ValueKey", "Switch", "Wrapper", "Wrapper2"} {
		key := scope.Lookup(name).Type().(*types.Named)
		// Named methods exclude compiler-generated forwarding methods for promoted core methods.
		for method := range key.Methods() {
			for param := range method.Signature().Params().Variables() {
				if isRegistryPointer(param.Type()) {
					methods[method.Name()] = true
				}
			}
		}
	}
	s.Equal(methods, testOnlyMethods)
}
