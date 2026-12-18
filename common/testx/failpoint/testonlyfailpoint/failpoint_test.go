//go:build test_dep

package testonlyfailpoint_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

var (
	faultKey  = testonlyfailpoint.NewFaultKey("testonly.fault", "Inject a test error.", testonlyfailpoint.ExactOnly)
	valueKey  = testonlyfailpoint.NewValueKey[int]("testonly.value", "Inject a test value.")
	switchKey = testonlyfailpoint.NewSwitch("testonly.switch", "Enable a test branch.")
	tenant    = testonlyfailpoint.NewDimension("tenant")
	wrapper   = testonlyfailpoint.NewWrapper("testonly.wrapper", "the test call", testonlyfailpoint.ExactOnly)
	wrapper2  = testonlyfailpoint.NewWrapper2("testonly.wrapper2", "the typed test call",
		func(first string) []testonlyfailpoint.ScopeValue {
			return []testonlyfailpoint.ScopeValue{tenant.Is(first)}
		},
		func(int) []testonlyfailpoint.ScopeValue { return nil })
)

func TestGuardedFaultKey(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	registry := testonlyfailpoint.NewRegistry()
	fp := failpoint.New(faultKey)
	t.Cleanup(registry.Set(fp, tenant.Matches("selected")))
	require.Same(t, fp, registry.Get(faultKey, tenant.Matches("selected")))

	ctx := testonlyfailpoint.WithScope(t.Context(), tenant.Is("selected"))
	injectedErr := errors.New("injected fault")
	fp.Return(injectedErr, testonlyfailpoint.Once)
	require.NoError(t, faultKey.Fail(ctx, registry, tenant.Is("other")))
	require.ErrorIs(t, faultKey.Fail(ctx, registry), injectedErr)
	err, injected := faultKey.Execute(ctx, registry)
	require.NoError(t, err)
	require.False(t, injected)

	fp.CallWith(func(_ context.Context, err error) error { return err })
	require.ErrorIs(t, faultKey.FailWith(ctx, registry, injectedErr), injectedErr)
	err, injected = faultKey.ExecuteWith(ctx, registry, injectedErr)
	require.ErrorIs(t, err, injectedErr)
	require.True(t, injected)
	err, injected = faultKey.ExecuteWith(ctx, registry, nil)
	require.NoError(t, err)
	require.True(t, injected)
}

func TestGuardedFaultGate(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	registry := testonlyfailpoint.NewRegistry()
	fp := testonlyfailpoint.New(faultKey)
	t.Cleanup(registry.Set(fp, testonlyfailpoint.AnyScope))
	gate := fp.Block(testonlyfailpoint.Once)

	type outcome struct {
		err      error
		injected bool
	}
	result := make(chan outcome, 1)
	go func() {
		err, injected := faultKey.Execute(ctx, registry)
		result <- outcome{err, injected}
	}()
	require.NoError(t, gate.WaitBlocked(ctx))
	injectedErr := errors.New("gate release")
	gate.UnblockOne(injectedErr)
	require.Equal(t, outcome{injectedErr, true}, await.Rcv(t, result))
	require.ErrorIs(t, gate.WaitBlocked(ctx), testonlyfailpoint.ErrNotBlocked)
}

func TestGuardedValueKeyAndSwitch(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	registry := testonlyfailpoint.NewRegistry()
	value := failpoint.New(valueKey)
	value.Return(42)
	t.Cleanup(registry.Set(value, testonlyfailpoint.AnyScope))
	switchFP := failpoint.New(switchKey).On()
	t.Cleanup(registry.Set(switchFP, tenant.Matches("selected")))

	got, injected := valueKey.Execute(t.Context(), registry)
	require.True(t, injected)
	require.Equal(t, 42, got)
	require.False(t, switchKey.Trip(t.Context(), registry, tenant.Is("other")))
	require.True(t, switchKey.Trip(t.Context(), registry, tenant.Is("selected")))
}

func TestGuardedFailpointsFromCtx(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	registry := testonlyfailpoint.NewRegistry()
	ctx := testonlyfailpoint.WithRegistry(t.Context(), registry)
	registries := testonlyfailpoint.Registries(ctx)
	require.Len(t, registries, 1)
	require.Same(t, registry, registries[0])
	require.Same(t, failpoint.FromCtx, testonlyfailpoint.FromCtx)

	injectedErr := errors.New("injected fault")
	fault := testonlyfailpoint.New(faultKey)
	fault.Return(injectedErr)
	t.Cleanup(registry.Set(fault, testonlyfailpoint.AnyScope))
	value := testonlyfailpoint.New(valueKey)
	value.Return(42)
	t.Cleanup(registry.Set(value, testonlyfailpoint.AnyScope))
	switchFP := testonlyfailpoint.New(switchKey).On()
	t.Cleanup(registry.Set(switchFP, testonlyfailpoint.AnyScope))

	require.ErrorIs(t, faultKey.Fail(ctx, testonlyfailpoint.FromCtx), injectedErr)
	err, injected := faultKey.Execute(ctx, testonlyfailpoint.FromCtx)
	require.ErrorIs(t, err, injectedErr)
	require.True(t, injected)

	fault.CallWith(func(_ context.Context, err error) error { return err })
	require.ErrorIs(t, faultKey.FailWith(ctx, testonlyfailpoint.FromCtx, injectedErr), injectedErr)
	err, injected = faultKey.ExecuteWith(ctx, testonlyfailpoint.FromCtx, injectedErr)
	require.ErrorIs(t, err, injectedErr)
	require.True(t, injected)

	got, injected := valueKey.Execute(ctx, testonlyfailpoint.FromCtx)
	require.Equal(t, 42, got)
	require.True(t, injected)
	require.True(t, switchKey.Trip(ctx, testonlyfailpoint.FromCtx))
}

func TestValueHookUsesTypedScopeAndCleansUp(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	registry := testonlyfailpoint.NewRegistry()
	type tenantID string
	scope := tenantID("selected")
	hook := testonlyfailpoint.NewValueHook(valueKey, 42, tenant.Matches[tenantID])
	require.Equal(t, tenantID(""), hook.ScopeOf())
	require.Panics(t, func() { hook.Apply(registry, string(scope)) })
	remove := hook.Apply(registry, scope)
	t.Cleanup(remove)

	value, found := valueKey.Execute(t.Context(), registry, tenant.Is(scope))
	require.True(t, found)
	require.Equal(t, 42, value)
	remove()
	_, found = valueKey.Execute(t.Context(), registry, tenant.Is(scope))
	require.False(t, found)
}

func TestGuardedWrappersEnabled(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	t.Run("Wrapper", func(t *testing.T) {
		t.Parallel()
		ctx, registry := t.Context(), testonlyfailpoint.NewRegistry()
		before, after := wrapper.Before(), wrapper.After()
		for _, key := range []testonlyfailpoint.FaultKey{before, after} {
			info, found := testonlyfailpoint.LookupKey(key.Name())
			require.True(t, found)
			require.Equal(t, testonlyfailpoint.KeyClassExactOnly, info.Class)
		}
		beforeFP, afterFP := testonlyfailpoint.New(before), testonlyfailpoint.New(after)
		t.Cleanup(registry.Set(beforeFP, testonlyfailpoint.AnyScope))
		t.Cleanup(registry.Set(afterFP, testonlyfailpoint.AnyScope))
		fault := errors.New("injected fault")
		beforeFP.Return(fault, testonlyfailpoint.Once)
		value, err := wrapper.Wrap(ctx, registry, "request", func() (int, error) {
			t.Fatal("Wrap ran the call after a before fault")
			return 7, nil
		})
		require.Equal(t, [2]any{0, fault}, [2]any{value, err})
		require.Zero(t, afterFP.TotalFires())

		afterFP.CallWith(func(_ context.Context, result testonlyfailpoint.Result[struct{}]) error {
			require.Equal(t, testonlyfailpoint.Result[struct{}]{Request: "request"}, result)
			return fault
		})
		calls := 0
		require.ErrorIs(t, wrapper.Do(ctx, registry, "request", func() error {
			calls++
			return nil
		}), fault)
		require.Equal(t, 1, calls)
		afterFP.Return(fault)
		err, injected := after.Execute(ctx, registry)
		require.Equal(t, [2]any{fault, true}, [2]any{err, injected})
	})

	t.Run("Wrapper2", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		registry := testonlyfailpoint.NewRegistry()
		beforeFP, afterFP := testonlyfailpoint.New(wrapper2.Before()), testonlyfailpoint.New(wrapper2.After())
		t.Cleanup(registry.Set(beforeFP, tenant.Matches("selected")))
		t.Cleanup(registry.Set(afterFP, tenant.Matches("selected")))
		fault := errors.New("injected fault")
		beforeFP.Return(fault, testonlyfailpoint.Once)
		require.ErrorIs(t, wrapper2.Do(ctx, registry, "selected", 2, func() error {
			t.Fatal("Do ran the call after a before fault")
			return nil
		}), fault)
		require.Zero(t, afterFP.TotalFires())

		callErr := errors.New("call error")
		afterFP.CallWith(func(_ context.Context, result testonlyfailpoint.Result[int]) error {
			require.Equal(t, testonlyfailpoint.Result[int]{
				Request: testonlyfailpoint.Args2[string, int]{First: "selected", Second: 2}, Response: 7, Err: callErr,
			}, result)
			return fault
		})
		calls := 0
		call := func() (int, error) {
			calls++
			return 7, callErr
		}
		value, err := wrapper2.Wrap(ctx, registry, "selected", 2, call)
		require.Equal(t, [2]any{0, fault}, [2]any{value, err})
		require.Equal(t, 1, calls)
		value, err = wrapper2.Wrap(ctx, registry, "other", 2, call)
		require.Equal(t, [2]any{7, callErr}, [2]any{value, err})
		require.Equal(t, 2, calls)
	})
}
