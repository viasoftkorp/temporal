//go:build !test_dep

package testonlyfailpoint_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/testonlyfailpoint"
)

var (
	faultKey  = testonlyfailpoint.NewFaultKey("testonly.fault", "Inject a test error.", testonlyfailpoint.ExactOnly)
	valueKey  = testonlyfailpoint.NewValueKey[int]("testonly.value", "Inject a test value.")
	switchKey = testonlyfailpoint.NewSwitch("testonly.switch", "Enable a test branch.")
	wrapper   = testonlyfailpoint.NewWrapper("testonly.wrapper", "the test call", testonlyfailpoint.ExactOnly)
	wrapper2  = testonlyfailpoint.NewWrapper2("testonly.wrapper2", "the typed test call",
		func(string) []testonlyfailpoint.ScopeValue { panic("scope ran with test hooks off") },
		func(int) []testonlyfailpoint.ScopeValue { panic("scope ran with test hooks off") })
)

// configured is a registry with a configured fault, value and switch, which a build without test_dep must ignore.
type configured struct {
	registry *testonlyfailpoint.Registry
	fault    *testonlyfailpoint.FaultFailpoint
	value    *testonlyfailpoint.Failpoint[int]
	sw       *testonlyfailpoint.SwitchFailpoint
}

func newConfigured(t *testing.T) configured {
	t.Helper()
	c := configured{
		registry: testonlyfailpoint.NewRegistry(),
		fault:    testonlyfailpoint.New(faultKey),
		value:    testonlyfailpoint.New(valueKey),
		sw:       testonlyfailpoint.New(switchKey).On(),
	}
	c.fault.Return(errors.New("configured fault"))
	c.value.Return(42)
	t.Cleanup(c.registry.Set(c.fault, testonlyfailpoint.AnyScope))
	t.Cleanup(c.registry.Set(c.value, testonlyfailpoint.AnyScope))
	t.Cleanup(c.registry.Set(c.sw, testonlyfailpoint.AnyScope))
	return c
}

func TestGuardedFailpointsDisabled(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	t.Run("the catalog still has the keys", func(t *testing.T) {
		t.Parallel()
		info, found := testonlyfailpoint.LookupKey(faultKey.Name())
		require.True(t, found)
		require.Equal(t, testonlyfailpoint.KeyClassExactOnly, info.Class)
	})

	for _, mode := range []struct {
		name     string
		registry func(configured) *testonlyfailpoint.Registry
		ctx      func(*testing.T, configured) context.Context
	}{
		{
			name:     "explicit registry",
			registry: func(c configured) *testonlyfailpoint.Registry { return c.registry },
			ctx:      func(t *testing.T, _ configured) context.Context { return t.Context() },
		},
		{
			name:     "registry from the context",
			registry: func(configured) *testonlyfailpoint.Registry { return testonlyfailpoint.FromCtx },
			ctx: func(t *testing.T, c configured) context.Context {
				return failpoint.WithRegistry(t.Context(), c.registry)
			},
		},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()

			t.Run("fault key", func(t *testing.T) {
				t.Parallel()
				c := newConfigured(t)
				ctx, registry := mode.ctx(t, c), mode.registry(c)
				require.NoError(t, faultKey.Fail(ctx, registry))
				require.NoError(t, faultKey.FailWith(ctx, registry, "argument"))
				err, injected := faultKey.Execute(ctx, registry)
				require.NoError(t, err)
				require.False(t, injected)
				err, injected = faultKey.ExecuteWith(ctx, registry, "argument")
				require.NoError(t, err)
				require.False(t, injected)
				require.Zero(t, c.fault.TotalFires())
			})

			t.Run("value key", func(t *testing.T) {
				t.Parallel()
				c := newConfigured(t)
				got, injected := valueKey.Execute(mode.ctx(t, c), mode.registry(c))
				require.Zero(t, got)
				require.False(t, injected)
				require.Zero(t, c.value.TotalFires())
			})

			t.Run("switch", func(t *testing.T) {
				t.Parallel()
				c := newConfigured(t)
				require.False(t, switchKey.Trip(mode.ctx(t, c), mode.registry(c)))
				require.Zero(t, c.sw.TotalFires())
			})
		})
	}

	t.Run("WithRegistry attaches nothing", func(t *testing.T) {
		t.Parallel()
		c := newConfigured(t)
		ctx := t.Context()
		guarded := testonlyfailpoint.WithRegistry(ctx, c.registry)
		require.Same(t, ctx, guarded)
		require.Empty(t, testonlyfailpoint.Registries(guarded))
	})
}

func TestValueHookRequiresTestDep(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()
	require.Panics(t, func() {
		testonlyfailpoint.NewValueHook(valueKey, 42, testonlyfailpoint.GlobalMatcher)
	})
}

func TestGuardedWrappersDisabled(t *testing.T) { //nolint:parallelsuitelint // Matches the neighboring hook tests.
	t.Parallel()

	for _, tc := range []struct {
		name string
		key  testonlyfailpoint.Wrapper
		wrap func(context.Context, *testonlyfailpoint.Registry, func() (int, error)) (int, error)
		do   func(context.Context, *testonlyfailpoint.Registry, func() error) error
	}{
		{
			name: "Wrapper", key: wrapper,
			wrap: func(ctx context.Context, r *testonlyfailpoint.Registry, call func() (int, error)) (int, error) {
				return wrapper.Wrap(ctx, r, "request", call)
			},
			do: func(ctx context.Context, r *testonlyfailpoint.Registry, call func() error) error {
				return wrapper.Do(ctx, r, "request", call)
			},
		},
		{
			name: "Wrapper2", key: wrapper2.Wrapper,
			wrap: func(ctx context.Context, r *testonlyfailpoint.Registry, call func() (int, error)) (int, error) {
				return wrapper2.Wrap(ctx, r, "first", 2, call)
			},
			do: func(ctx context.Context, r *testonlyfailpoint.Registry, call func() error) error {
				return wrapper2.Do(ctx, r, "first", 2, call)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, registry := t.Context(), testonlyfailpoint.NewRegistry()
			for _, key := range []testonlyfailpoint.FaultKey{tc.key.Before(), tc.key.After()} {
				fp := testonlyfailpoint.New(key)
				fp.Call(func(context.Context) error {
					t.Fatal("fault callback ran with test hooks off")
					return nil
				})
				t.Cleanup(registry.Set(fp, testonlyfailpoint.AnyScope))
				err, injected := key.Execute(ctx, registry)
				require.NoError(t, err)
				require.False(t, injected)
				t.Cleanup(func() { require.Zero(t, fp.TotalFires()) })
			}

			callErr := errors.New("call error")
			wrapCalls := 0
			value, err := tc.wrap(ctx, registry, func() (int, error) {
				wrapCalls++
				return 7, callErr
			})
			require.Equal(t, 1, wrapCalls)
			require.Equal(t, [2]any{7, callErr}, [2]any{value, err})

			doCalls := 0
			err = tc.do(ctx, registry, func() error {
				doCalls++
				return callErr
			})
			require.Equal(t, 1, doCalls)
			require.ErrorIs(t, err, callErr)
		})
	}
}
