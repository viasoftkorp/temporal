//go:build test_dep

package testonlyfailpoint

// Enabled is true when test hooks exist, that is with the test_dep build tag. Wrap work that only a
// hook needs, such as building its scope, in `if Enabled { ... }`: the compiler removes the block
// when Enabled is false.
const Enabled = true
