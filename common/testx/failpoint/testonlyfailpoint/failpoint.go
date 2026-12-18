package testonlyfailpoint

import (
	"context"

	"go.temporal.io/testx/failpoint"
)

type (
	Registry          = failpoint.Registry
	Failpoint[T any]  = failpoint.Failpoint[T]
	FaultFailpoint    = failpoint.FaultFailpoint
	SwitchFailpoint   = failpoint.SwitchFailpoint
	Handle            = failpoint.Handle
	KeyOf[F Handle]   = failpoint.KeyOf[F]
	Option            = failpoint.Option
	Recurrence        = failpoint.Recurrence
	Gate              = failpoint.Gate
	Dimension         = failpoint.Dimension
	ScopeValue        = failpoint.ScopeValue
	Scope             = failpoint.Scope
	Matcher           = failpoint.Matcher
	KeyOption         = failpoint.KeyOption
	KeyClass          = failpoint.KeyClass
	KeyKind           = failpoint.KeyKind
	KeyInfo           = failpoint.KeyInfo
	KeyRegistrations  = failpoint.KeyRegistrations
	RegistrationState = failpoint.RegistrationState
	Args2[A, B any]   = failpoint.Args2[A, B]
	Result[T any]     = failpoint.Result[T]
)

const (
	Once              = failpoint.Once
	KeyClassWildcard  = failpoint.KeyClassWildcard
	KeyClassExactOnly = failpoint.KeyClassExactOnly
	KeyKindSwitch     = failpoint.KeyKindSwitch
	KeyKindFault      = failpoint.KeyKindFault
)

var (
	NewRegistry   = failpoint.NewRegistry
	FromCtx       = failpoint.FromCtx
	Registries    = failpoint.Registries
	Times         = failpoint.Times
	OnLastFire    = failpoint.OnLastFire
	ErrNotBlocked = failpoint.ErrNotBlocked
	NewDimension  = failpoint.NewDimension
	AnyScope      = failpoint.AnyScope
	WithScope     = failpoint.WithScope
	ScopeFrom     = failpoint.ScopeFrom
	MatchScope    = failpoint.MatchScope
	ExactOnly     = failpoint.ExactOnly
	Keys          = failpoint.Keys
	LookupKey     = failpoint.LookupKey
)

// WithRegistry appends a registry to the context when enabled. A nil registry is ignored.
func WithRegistry(ctx context.Context, registry *Registry) context.Context {
	if !Enabled {
		return ctx
	}
	return failpoint.WithRegistry(ctx, registry)
}

// DeclareError makes err nameable by rules and returns it unchanged. Call it at package level.
func DeclareError(name string, err error) error {
	//nolint:failpointlint // The error is declared at the caller's package level.
	return failpoint.DeclareError(name, err)
}

// New creates a disabled failpoint for key. Register it with [Registry.Set].
func New[F Handle](key KeyOf[F]) F {
	return failpoint.New(key)
}

// When fires an action only when pred accepts the execution argument.
func When[A any](pred func(A) bool) Option {
	return failpoint.When(pred)
}

type coreFaultKey = failpoint.FaultKey

// FaultKey is a [failpoint.FaultKey] whose execution methods require test_dep.
type FaultKey struct{ coreFaultKey }

// NewFaultKey declares a fault key in the core catalog.
func NewFaultKey(name, description string, opts ...KeyOption) FaultKey {
	//nolint:failpointlint // The underlying key is declared at the caller's package level.
	return FaultKey{failpoint.NewFaultKey(name, description, opts...)}
}

// Fail returns the error from [failpoint.FaultKey.Fail] when enabled.
func (k FaultKey) Fail(ctx context.Context, registry *Registry, scope ...ScopeValue) error {
	if !Enabled {
		return nil
	}
	return k.coreFaultKey.Fail(ctx, registry, scope...)
}

// FailWith is Fail with an argument for configured callbacks.
func (k FaultKey) FailWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) error {
	if !Enabled {
		return nil
	}
	return k.coreFaultKey.FailWith(ctx, registry, arg, scope...)
}

// Execute is Fail that also reports whether an outcome was injected.
//
//nolint:revive // The injected outcome comes first, as in the core API.
func (k FaultKey) Execute(ctx context.Context, registry *Registry, scope ...ScopeValue) (err error, injected bool) {
	if !Enabled {
		return nil, false
	}
	return k.coreFaultKey.Execute(ctx, registry, scope...)
}

// ExecuteWith is Execute with an argument for configured callbacks.
//
//nolint:revive // The injected outcome comes first, as in the core API.
func (k FaultKey) ExecuteWith(ctx context.Context, registry *Registry, arg any, scope ...ScopeValue) (err error, injected bool) {
	if !Enabled {
		return nil, false
	}
	return k.coreFaultKey.ExecuteWith(ctx, registry, arg, scope...)
}

type coreValueKey[T any] = failpoint.ValueKey[T]

// ValueKey is a [failpoint.ValueKey] whose execution methods require test_dep.
type ValueKey[T any] struct{ coreValueKey[T] }

// NewValueKey declares a value key in the core catalog.
func NewValueKey[T any](name, description string, opts ...KeyOption) ValueKey[T] {
	//nolint:failpointlint // The underlying key is declared at the caller's package level.
	return ValueKey[T]{failpoint.NewValueKey[T](name, description, opts...)}
}

// Execute reports the injected value, if any, when enabled.
func (k ValueKey[T]) Execute(ctx context.Context, registry *Registry, scope ...ScopeValue) (value T, injected bool) {
	if !Enabled {
		return value, false
	}
	return k.coreValueKey.Execute(ctx, registry, scope...)
}

type coreSwitch = failpoint.Switch

// Switch is a [failpoint.Switch] whose execution methods require test_dep.
type Switch struct{ coreSwitch }

// NewSwitch declares a switch in the core catalog.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	//nolint:failpointlint // The underlying key is declared at the caller's package level.
	return Switch{failpoint.NewSwitch(name, description, opts...)}
}

// Trip reports whether the switch is on for the scope when enabled.
func (k Switch) Trip(ctx context.Context, registry *Registry, scope ...ScopeValue) bool {
	if !Enabled {
		return false
	}
	return k.coreSwitch.Trip(ctx, registry, scope...)
}

type globalScope struct{}

// GlobalScope is the scope for hooks registered with [GlobalMatcher].
var GlobalScope = globalScope{}

// GlobalMatcher lets a native value hook use the global scope in a test harness.
func GlobalMatcher(globalScope) Matcher { return AnyScope }

// Hook bundles a key and value for callers that supply the scope at runtime.
type Hook struct {
	scope any
	apply func(*Registry, any, *Matcher) func()
}

// ScopeOf returns the zero value of the hook's scope type, so that a caller can choose the scope
// to apply the hook in by that type.
func (h Hook) ScopeOf() any {
	if !Enabled {
		//nolint:forbidigo // Using a hook without test_dep is a test configuration error.
		panic("testonlyfailpoint.Hook used but hooks are disabled: use -tags=test_dep when running go test")
	}
	return h.scope
}

// Apply registers the hook in the given scope and returns its cleanup function.
// The registry must be non-nil.
func (h Hook) Apply(registry *Registry, scope any) func() {
	if !Enabled {
		//nolint:forbidigo // Using a hook without test_dep is a test configuration error.
		panic("testonlyfailpoint.Hook used but hooks are disabled: use -tags=test_dep when running go test")
	}
	return h.apply(registry, scope, nil)
}

// ApplyWithMatcher registers the hook using a caller-supplied matcher for native values.
// The registry must be non-nil.
func (h Hook) ApplyWithMatcher(registry *Registry, scope any, matcher Matcher) func() {
	if !Enabled {
		return h.Apply(registry, scope)
	}
	return h.apply(registry, scope, &matcher)
}

// NewValueHook binds a native value to a key for a caller that supplies the scope at runtime.
// Pass a dimension's Matches method for scoped hooks, or GlobalMatcher for global hooks.
func NewValueHook[T any, S any](key ValueKey[T], value T, matcher func(S) Matcher) Hook {
	if !Enabled {
		//nolint:forbidigo // Using a hook without test_dep is a test configuration error.
		panic("testonlyfailpoint.NewValueHook called but hooks are disabled: use -tags=test_dep when running go test")
	}
	var zero S
	return Hook{
		scope: zero,
		apply: func(registry *Registry, scope any, override *Matcher) func() {
			typedScope, ok := scope.(S)
			if !ok {
				//nolint:forbidigo // A mismatched scope is a test configuration error.
				panic("testonlyfailpoint: scope type mismatch")
			}
			if override == nil {
				selected := matcher(typedScope)
				override = &selected
			}
			fp := New(key)
			fp.Return(value)
			return registry.Set(fp, *override)
		},
	}
}

type coreWrapper = failpoint.Wrapper

// Wrapper is a [failpoint.Wrapper] whose fault injection requires test_dep.
type Wrapper struct{ coreWrapper }

// NewWrapper declares the before and after fault keys of a call in the core catalog.
func NewWrapper(name, call string, opts ...KeyOption) Wrapper {
	//nolint:failpointlint // The underlying keys are declared at the caller's package level.
	return Wrapper{failpoint.NewWrapper(name, call, opts...)}
}

// Before returns the guarded fault key for the start of the call.
func (k Wrapper) Before() FaultKey {
	return FaultKey{k.coreWrapper.Before()}
}

// After returns the guarded fault key for the end of the call.
func (k Wrapper) After() FaultKey {
	return FaultKey{k.coreWrapper.After()}
}

// Wrap runs the call with before and after fault injection when enabled.
// Without test_dep, it runs the call directly.
func (k Wrapper) Wrap[T any](ctx context.Context, registry *Registry, request any, call func() (T, error), scope ...ScopeValue) (T, error) {
	if !Enabled {
		return call()
	}
	return k.coreWrapper.Wrap(ctx, registry, request, call, scope...)
}

// Do is Wrap for a call that returns only an error.
func (k Wrapper) Do(ctx context.Context, registry *Registry, request any, call func() error, scope ...ScopeValue) error {
	if !Enabled {
		return call()
	}
	return k.coreWrapper.Do(ctx, registry, request, call, scope...)
}

// Wrapper2 is a [failpoint.Wrapper2] whose fault injection and scope functions require test_dep.
type Wrapper2[A, B any] struct {
	Wrapper
	core failpoint.Wrapper2[A, B]
}

// NewWrapper2 declares the keys of a call and takes scope functions for its two arguments.
func NewWrapper2[A, B any](name, call string, scopeA func(A) []ScopeValue, scopeB func(B) []ScopeValue, opts ...KeyOption) Wrapper2[A, B] {
	//nolint:failpointlint // The underlying keys are declared at the caller's package level.
	core := failpoint.NewWrapper2(name, call, scopeA, scopeB, opts...)
	return Wrapper2[A, B]{Wrapper: Wrapper{core.Wrapper}, core: core}
}

// Wrap runs the call with fault injection scoped to its arguments when enabled.
// Without test_dep, it runs the call directly.
func (k Wrapper2[A, B]) Wrap[T any](ctx context.Context, registry *Registry, first A, second B, call func() (T, error)) (T, error) {
	if !Enabled {
		return call()
	}
	k.core.Wrapper = k.coreWrapper
	return k.core.Wrap(ctx, registry, first, second, call)
}

// Do is Wrap for a call that returns only an error.
func (k Wrapper2[A, B]) Do(ctx context.Context, registry *Registry, first A, second B, call func() error) error {
	if !Enabled {
		return call()
	}
	k.core.Wrapper = k.coreWrapper
	return k.core.Do(ctx, registry, first, second, call)
}
