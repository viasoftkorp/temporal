package failpoint

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// Dimension names one aspect that a call site can tell about an execution, such as the tenant it
// runs for. The package gives dimensions no meaning; the code that declares one does.
type Dimension struct {
	name string
}

// NewDimension returns the dimension with the given name. It panics on an empty name, which would
// make a Matcher that matches every execution.
func NewDimension(name string) Dimension {
	if name == "" {
		//nolint:forbidigo // an empty dimension name is a programming error
		panic("failpoint: empty dimension name")
	}
	return Dimension{name: name}
}

// Is returns the value that a call site reports for the dimension. The value can be of any
// string-based type, such as a namespace ID, and is compared as a string.
func (d Dimension) Is[V ~string](value V) ScopeValue {
	return ScopeValue{dimension: d, value: string(value)}
}

// Matches returns a Matcher for executions that report value for the dimension. The value can be
// of any string-based type. The zero Dimension matches every scope.
func (d Dimension) Matches[V ~string](value V) Matcher {
	if d == (Dimension{}) {
		return Matcher{}
	}
	return Matcher{pairs: [maxScopeValues]ScopeValue{{dimension: d, value: string(value)}}, n: 1}
}

// ScopeValue is a value of one dimension.
type ScopeValue struct {
	dimension Dimension
	value     string
}

// String returns the dimension and the value as name=value.
func (v ScopeValue) String() string {
	return v.dimension.name + "=" + v.value
}

// Dimension returns the dimension that the value belongs to.
func (v ScopeValue) Dimension() Dimension {
	return v.dimension
}

// Value returns the value of the dimension.
func (v ScopeValue) Value() string {
	return v.value
}

// Scope is what a call site knows about an execution.
type Scope = []ScopeValue

// formatScope returns the values of the scope as space-separated name=value pairs.
func formatScope(scope Scope) string {
	if len(scope) == 0 {
		return "no scope"
	}
	parts := make([]string, len(scope))
	for i, v := range scope {
		parts[i] = v.String()
	}
	return strings.Join(parts, " ")
}

// Matcher selects executions reporting every dimension value in it. The zero Matcher selects all
// executions. Equal selections compare equal as Go values.
type Matcher struct {
	pairs [maxScopeValues]ScopeValue
	n     int
}

// AnyScope is the Matcher of a failpoint that applies to every execution.
var AnyScope Matcher

// And intersects two matchers. It panics beyond the pair limit or when a dimension would be redundant or
// conflicting.
func (m Matcher) And(other Matcher) Matcher {
	if m.n+other.n > maxScopeValues {
		//nolint:forbidigo // too many pairs is a programming error
		panic(fmt.Sprintf("failpoint: a matcher has at most %d pairs, got %d", maxScopeValues, m.n+other.n))
	}
	for _, p := range other.pairs[:other.n] {
		if slices.ContainsFunc(m.pairs[:m.n], func(q ScopeValue) bool { return q.dimension == p.dimension }) {
			//nolint:forbidigo // a repeated dimension is a programming error
			panic(fmt.Sprintf("failpoint: a matcher has dimension %q twice", p.dimension.name))
		}
		m.pairs[m.n] = p
		m.n++
	}
	slices.SortFunc(m.pairs[:m.n], func(a, b ScopeValue) int {
		return cmp.Or(cmp.Compare(a.dimension.name, b.dimension.name), cmp.Compare(a.value, b.value))
	})
	return m
}

func (m Matcher) String() string {
	if m.any() {
		return "any scope"
	}
	parts := make([]string, m.n)
	for i, p := range m.pairs[:m.n] {
		parts[i] = p.String()
	}
	return strings.Join(parts, " and ")
}

func (m Matcher) any() bool {
	return m.n == 0
}

func (m Matcher) matches(scope Scope) bool {
	for _, p := range m.pairs[:m.n] {
		if !slices.Contains(scope, p) {
			return false
		}
	}
	return true
}

// missingFrom reports whether filling in missing dimensions could make the matcher apply.
func (m Matcher) missingFrom(scope Scope) bool {
	missing := false
	for _, p := range m.pairs[:m.n] {
		present := false
		for _, v := range scope {
			if v.dimension == p.dimension {
				if v.value != p.value {
					return false
				}
				present = true
			}
		}
		missing = missing || !present
	}
	return missing
}

func (m Matcher) subsetOf(other Matcher) bool {
	for _, p := range m.pairs[:m.n] {
		if !slices.Contains(other.pairs[:other.n], p) {
			return false
		}
	}
	return true
}

// Deriver fills a missing dimension using another dimension. Lookup runs on the execution goroutine and
// must be fast and nonblocking.
type Deriver struct {
	From, To Dimension
	Lookup   func(from string) (to string, ok bool)
}

// Derive fills a missing To value when Lookup can resolve From. It may append to the input slice.
func (d Deriver) Derive(scope Scope) Scope {
	var from string
	var hasFrom bool
	for _, v := range scope {
		switch v.dimension {
		case d.To:
			return scope
		case d.From:
			from, hasFrom = v.value, true
		default:
		}
	}
	if !hasFrom {
		return scope
	}
	if to, ok := d.Lookup(from); ok {
		scope = append(scope, ScopeValue{dimension: d.To, value: to})
	}
	return scope
}
