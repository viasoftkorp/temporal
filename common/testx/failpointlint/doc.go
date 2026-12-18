// Package failpointlint provides a Go analyzer that requires a nil check on the failpoint
// registry before every failpoint call.
//
//	go build -C common/testx/failpointlint -o ../../../.bin/failpointlint ./cmd/failpointlint
//	.bin/failpointlint ./...
//
// (from the repository root; the module is not part of the root module's build)
//
// A call is a method named Trip, Fail, FailWith, Wrap or Do, declared in
// go.temporal.io/testx/failpoint, with a *failpoint.Registry parameter. Key types do not matter.
// The check skips _test.go files and the failpoint package itself. Silence a call with
// //nolint:failpointlint and a reason; golangci-lint applies it.
//
// The registry expression must be known to be non-nil at the call, by one of:
//
//	if r != nil && K.Trip(ctx, r) {}          // left operand of &&; also r == nil || K.Trip(ctx, r)
//	if r := x.reg; r != nil && K.Trip(ctx, r) // bound in the if statement
//	if r != nil { K.Trip(ctx, r) }            // enclosing if body; "if r == nil {} else { ... }" too
//	if r == nil || other { return }      // earlier early exit in an enclosing block
//
// Wrap and Do run only their call for a nil registry, so they need no guard when every argument is
// cheap, such as a constant, a variable, a field or a function literal. Build the scope in a
// variable before the call, in a function that returns nil without a registry.
//
// The check is syntactic and conservative. The registry expression must be identifiers and field
// selectors, and a guard stops counting once that expression is reassigned or has its address
// taken before the call, including anywhere in an enclosing loop or in a closure that may run later.
//
// The analyzer checks the arguments of Get and Call of testonlyfailpoint and of the server's
// testhooks package that forwards to it. It also checks the receivers and arguments of the
// guarded execution methods on testonlyfailpoint keys and wrappers. Without test_dep, Wrap and
// Do run the business callback and the compiler removes the other checked calls. Evaluating a
// receiver or argument can still do work.
// Plain expressions include constants, variables, fields, conversions, and Dimension.Is calls
// with a plain receiver and value. Wrap and Do also accept function literals. Use
// `if testonlyfailpoint.Enabled { ... }` or `testonlyfailpoint.Enabled && ...` to guard work needed by the call.
// For Wrap and Do, guard fault setup with Enabled and keep the callback running in both builds.
//
// Calls to failpoint.NewSwitch and failpoint.NewFaultKey must be part of a package-level var
// initializer and outside any function literal. The same applies to testonlyfailpoint.NewSwitch,
// testonlyfailpoint.NewFaultKey, testonlyfailpoint.NewValueKey, the wrapper constructors,
// and DeclareError in both packages. This registers each declaration once during package
// initialization, so it is available when rules are configured. The declaration check includes
// _test.go files and exempts the failpoint package and its own tests. Silence a declaration with
// //nolint:failpointlint // followed by a reason.
package failpointlint
