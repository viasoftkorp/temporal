//go:build !test_dep

package testonlyfailpoint

// Enabled is false without the test_dep build tag: see Enabled in test_impl.go.
const Enabled = false
