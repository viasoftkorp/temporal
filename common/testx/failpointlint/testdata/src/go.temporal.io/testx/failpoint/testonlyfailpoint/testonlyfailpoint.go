// Package testonlyfailpoint is a stub with the call shapes failpointlint recognizes.
package testonlyfailpoint

import (
	"context"

	"go.temporal.io/testx/failpoint"
)

const Enabled = false

type Key[T any, S any] struct{}

func Get[T any, S any](*Registry, Key[T, S], S) (T, bool) { var zero T; return zero, false }

func Call[S any](*Registry, Key[func(), S], S) {}

type Registry = failpoint.Registry
type Dimension = failpoint.Dimension
type ScopeValue = failpoint.ScopeValue
type KeyOption interface{}

var (
	FromCtx      = &Registry{}
	NewDimension = failpoint.NewDimension
)

type FaultKey struct{}

func NewFaultKey(string, string) FaultKey { return FaultKey{} }

func (FaultKey) Fail(context.Context, *Registry, ...ScopeValue) error { return nil }

func (FaultKey) FailWith(context.Context, *Registry, any, ...ScopeValue) error { return nil }

func (FaultKey) Execute(context.Context, *Registry, ...ScopeValue) (error, bool) { return nil, false }

func (FaultKey) ExecuteWith(context.Context, *Registry, any, ...ScopeValue) (error, bool) {
	return nil, false
}

type ValueKey[T any] struct{}

func NewValueKey[T any](string, string) ValueKey[T] { return ValueKey[T]{} }

func (ValueKey[T]) Execute(context.Context, *Registry, ...ScopeValue) (T, bool) {
	var zero T
	return zero, false
}

type Switch struct{}

func NewSwitch(string, string) Switch { return Switch{} }

func (Switch) Trip(context.Context, *Registry, ...ScopeValue) bool { return false }

type Wrapper struct{}

func NewWrapper(string, string, ...KeyOption) Wrapper { return Wrapper{} }

func (Wrapper) Before() FaultKey { return FaultKey{} }

func (Wrapper) Wrap[T any](_ context.Context, _ *Registry, _ any, call func() (T, error), _ ...ScopeValue) (T, error) {
	return call()
}

func (Wrapper) Do(_ context.Context, _ *Registry, _ any, call func() error, _ ...ScopeValue) error {
	return call()
}

type Wrapper2[A, B any] struct{ Wrapper }

func NewWrapper2[A, B any](string, string, func(A) []ScopeValue, func(B) []ScopeValue, ...KeyOption) Wrapper2[A, B] {
	return Wrapper2[A, B]{}
}

func (Wrapper2[A, B]) Wrap[T any](_ context.Context, _ *Registry, _ A, _ B, call func() (T, error)) (T, error) {
	return call()
}

func (Wrapper2[A, B]) Do(_ context.Context, _ *Registry, _ A, _ B, call func() error) error {
	return call()
}

func DeclareError(_ string, err error) error { return err }
