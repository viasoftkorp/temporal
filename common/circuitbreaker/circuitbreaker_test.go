package circuitbreaker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/server/common/dynamicconfig"
)

type TSCBWithDynamicSettingsTestSuite struct {
	suite.Suite
}

func TestTSCBWithDynamicSettings(t *testing.T) {
	suite.Run(t, &TSCBWithDynamicSettingsTestSuite{})
}

func TestBasic(t *testing.T) {
	s := assert.New(t)

	name := "test-tscb"
	tscb := NewTwoStepCircuitBreakerWithDynamicSettings(Settings{Name: name})
	tscb.UpdateSettings(dynamicconfig.CircuitBreakerSettings{})
	s.Equal(name, tscb.Name())

	doneFn, err := tscb.Allow()
	s.NoError(err)
	doneFn(true)
}

func TestDynamicSettings(t *testing.T) {
	s := assert.New(t)

	tscb := NewTwoStepCircuitBreakerWithDynamicSettings(Settings{})
	tscb.UpdateSettings(dynamicconfig.CircuitBreakerSettings{})
	cb1 := tscb.cb.Load()

	// should not change
	tscb.UpdateSettings(dynamicconfig.CircuitBreakerSettings{})
	cb2 := tscb.cb.Load()
	s.Equal(cb2, cb1)

	// should change
	tscb.UpdateSettings(dynamicconfig.CircuitBreakerSettings{
		MaxRequests: 2,
		Interval:    3600 * time.Second,
		Timeout:     30 * time.Second,
	})
	cb3 := tscb.cb.Load()
	s.NotEqual(cb3, cb2)
}

// BenchmarkAllowOpenBreaker measures Allow on an open breaker: the cost of each rejection.
func BenchmarkAllowOpenBreaker(b *testing.B) {
	tscb := NewTwoStepCircuitBreakerWithDynamicSettings(Settings{})
	tscb.UpdateSettings(dynamicconfig.CircuitBreakerSettings{Timeout: time.Hour})
	for range 6 {
		done, err := tscb.Allow()
		if err != nil {
			b.Fatal(err)
		}
		done(false)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := tscb.Allow(); err == nil {
			b.Fatal("expected the breaker to be open")
		}
	}
}

// BenchmarkAllowClosedBreaker measures Allow and done on a closed breaker: the cost per request
// while the destination is healthy.
func BenchmarkAllowClosedBreaker(b *testing.B) {
	tscb := NewTwoStepCircuitBreakerWithDynamicSettings(Settings{})
	tscb.UpdateSettings(dynamicconfig.CircuitBreakerSettings{})
	b.ReportAllocs()
	for b.Loop() {
		done, err := tscb.Allow()
		if err != nil {
			b.Fatal(err)
		}
		done(true)
	}
}
