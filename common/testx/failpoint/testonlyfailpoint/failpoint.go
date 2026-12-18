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
	Action            = failpoint.Action
	Event             = failpoint.Event
	Decision          = failpoint.Decision
	Fire              = failpoint.Fire
	Activation        = failpoint.Activation
	KeyClass          = failpoint.KeyClass
	KeyKind           = failpoint.KeyKind
	KeyInfo           = failpoint.KeyInfo
	KeyRegistrations  = failpoint.KeyRegistrations
	RegistrationState = failpoint.RegistrationState
	Args2[A, B any]   = failpoint.Args2[A, B]
	Result[T any]     = failpoint.Result[T]
	KeyPattern        = failpoint.KeyPattern
	Rule              = failpoint.Rule
	RuleSet           = failpoint.RuleSet
	Fault             = failpoint.Fault
	Delay             = failpoint.Delay
	RuleSpec          = failpoint.RuleSpec
	RuleSetSpec       = failpoint.RuleSetSpec
	FaultSpec         = failpoint.FaultSpec
	DelaySpec         = failpoint.DelaySpec
	ErrorNames        = failpoint.ErrorNames
	RuleSetApplier    = failpoint.RuleSetApplier
	ApplyResult       = failpoint.ApplyResult
)

const (
	Once              = failpoint.Once
	ActionNone        = failpoint.ActionNone
	ActionReturn      = failpoint.ActionReturn
	ActionCall        = failpoint.ActionCall
	ActionBlock       = failpoint.ActionBlock
	ActionPause       = failpoint.ActionPause
	ActionPanic       = failpoint.ActionPanic
	KeyClassWildcard  = failpoint.KeyClassWildcard
	KeyClassExactOnly = failpoint.KeyClassExactOnly
	KeyKindSwitch     = failpoint.KeyKindSwitch
	KeyKindFault      = failpoint.KeyKindFault
)

var (
	NewRegistry       = failpoint.NewRegistry
	FromCtx           = failpoint.FromCtx
	Registries        = failpoint.Registries
	Times             = failpoint.Times
	OnLastFire        = failpoint.OnLastFire
	ErrNotBlocked     = failpoint.ErrNotBlocked
	NewDimension      = failpoint.NewDimension
	AnyScope          = failpoint.AnyScope
	WithScope         = failpoint.WithScope
	ScopeFrom         = failpoint.ScopeFrom
	MatchScope        = failpoint.MatchScope
	ExactOnly         = failpoint.ExactOnly
	Keys              = failpoint.Keys
	LookupKey         = failpoint.LookupKey
	DecodeRules       = failpoint.DecodeRules
	ErrorName         = failpoint.ErrorName
	ResolveError      = failpoint.ResolveError
	NewRuleSetApplier = failpoint.NewRuleSetApplier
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
