package failpoint_test

import (
	"strings"
	"sync/atomic"

	"go.temporal.io/testx/failpoint"
)

// Declare shared keys once to avoid duplicate-name panics.
var (
	testSwitch    = failpoint.NewSwitch("test.switch", "test key")
	scopeSwitch   = failpoint.NewSwitch("scope.a", "test key")
	noChaosSwitch = failpoint.NewSwitch("test.only", "test key", failpoint.NoChaos)
	intKey        = failpoint.NewKey[int]("test.int", "test key")
	errorKey      = failpoint.NewKey[error]("test.error", "test key")

	tenant = failpoint.NewDimension("tenant")
	region = failpoint.NewDimension("region")
	zone   = failpoint.NewDimension("zone")

	deriveSwitch = failpoint.NewSwitch("derive.a", "test key")
)

func regionDeriver(calls *atomic.Int32) failpoint.Deriver {
	return countingDeriver(region, "r1", calls)
}

func countingDeriver(to failpoint.Dimension, value string, calls *atomic.Int32) failpoint.Deriver {
	return failpoint.Deriver{From: tenant, To: to, Lookup: func(from string) (string, bool) {
		calls.Add(1)
		if from == "t1" {
			return value, true
		}
		return "", false
	}}
}

// sequence returns the result of n trips of key, as a string of 1 (tripped) and 0.
func sequence(registry *failpoint.Registry, key failpoint.Switch, n int, scope ...failpoint.ScopeValue) string {
	var b strings.Builder
	for range n {
		if key.Trip(registry, scope...) {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
	}
	return b.String()
}
