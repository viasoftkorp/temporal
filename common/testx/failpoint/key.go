package failpoint

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
)

var (
	keysMu       sync.Mutex
	declaredKeys = map[string]keyInfo{}
)

type keyInfo struct {
	description string
	noChaos     bool
	// valueType is the type of the value of a Key[T], nil for a Switch.
	valueType reflect.Type
}

var errorType = reflect.TypeFor[error]()

// KeyOption changes how a key is declared.
type KeyOption func(*keyInfo)

// NoChaos declares a key that rules never fire. Use it for a key whose firing is not legal
// behavior of the production code, such as a test's synchronization point. A pattern skips the key
// and a rule that names it is an error; a failpoint that a test registers still fires it.
func NoChaos(info *keyInfo) {
	info.noChaos = true
}

// KeyClass says whether rules can fire a key by pattern. Only a switch or an error key can be
// fired by a rule at all, see KeyInfo.ValueType.
type KeyClass int

const (
	// KeyClassChaos is the class of a key that a pattern can fire.
	KeyClassChaos KeyClass = iota
	// KeyClassNoChaos is the class of a key declared with NoChaos.
	KeyClassNoChaos
)

func (c KeyClass) String() string {
	if c == KeyClassNoChaos {
		return "NoChaos"
	}
	return "Chaos"
}

// KeyInfo describes a declared key.
type KeyInfo struct {
	Name        string
	Description string
	Class       KeyClass
	// ValueType is the type of the value of a Key[T], and nil for a Switch.
	ValueType reflect.Type
	// Switch holds the declared switch or is zero for a value key.
	Switch Switch
}

func (k keyInfo) info(name string) KeyInfo {
	class := KeyClassChaos
	if k.noChaos {
		class = KeyClassNoChaos
	}
	info := KeyInfo{Name: name, Description: k.description, Class: class, ValueType: k.valueType}
	if k.valueType == nil {
		info.Switch = Switch{key: Key[bool]{name: name}}
	}
	return info
}

// Keys returns the keys that were declared so far, sorted by name.
func Keys() []KeyInfo {
	keysMu.Lock()
	defer keysMu.Unlock()
	keys := make([]KeyInfo, 0, len(declaredKeys))
	for name, info := range declaredKeys {
		keys = append(keys, info.info(name))
	}
	slices.SortFunc(keys, func(a, b KeyInfo) int { return strings.Compare(a.Name, b.Name) })
	return keys
}

// KeyOf associates a key with its failpoint type.
type KeyOf[F any] interface {
	AnyKey
	// NewFailpoint returns a failpoint for the key, which is off.
	NewFailpoint() F
}

// AnyKey is a key of either kind.
type AnyKey interface {
	Name() string
	anyKey()
}

// A description is required so every declaration can be reported.
func declare(name, desc string, valueType reflect.Type, opts []KeyOption) {
	if name == "" {
		//nolint:forbidigo // an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	if strings.Contains(name, "*") {
		//nolint:forbidigo // a name with a wildcard cannot be named exactly by a rule
		panic(fmt.Sprintf("failpoint: key %q contains \"*\", which a rule reads as a pattern", name))
	}
	if desc == "" {
		//nolint:forbidigo // an undocumented key is a programming error
		panic(fmt.Sprintf("failpoint: key %q has no description", name))
	}
	keysMu.Lock()
	defer keysMu.Unlock()
	if _, ok := declaredKeys[name]; ok {
		//nolint:forbidigo // duplicate key is a programming error
		panic(fmt.Sprintf("failpoint: duplicate key %q", name))
	}
	info := keyInfo{description: desc, valueType: valueType}
	for _, opt := range opts {
		opt(&info)
	}
	declaredKeys[name] = info
}

func declaredDescription(name string) string {
	keysMu.Lock()
	defer keysMu.Unlock()
	return declaredKeys[name].description
}

// Switch is a failpoint key for taking an alternate branch.
type Switch struct {
	key Key[bool]
}

// NewSwitch declares a named switch. It panics on duplicate names, wildcards, or an empty name or
// description. An empty name is reserved for the zero key.
func NewSwitch(name, description string, opts ...KeyOption) Switch {
	declare(name, description, nil, opts)
	return Switch{key: Key[bool]{name: name}}
}

// Name returns the failpoint name.
func (k Switch) Name() string {
	return k.key.name
}

// Description says where the failpoint fires and what tests use it for, as given to NewSwitch. It
// is empty for an undeclared key.
func (k Switch) Description() string {
	return k.key.Description()
}

func (k Switch) String() string {
	return k.key.name
}

func (k Switch) anyKey() {}

// NewFailpoint returns a failpoint for the switch, which is off.
func (k Switch) NewFailpoint() *SwitchFailpoint {
	return &SwitchFailpoint{engine: k.key.NewFailpoint()}
}

// Trip reports whether the switch takes its alternate branch. A matching registration overrides rules,
// even if disabled. Only On trips a registered switch. Otherwise the first matching rule decides.
//
// A nil registry returns false. A non-nil registry records every execution.
func (k Switch) Trip(registry *Registry, scope ...ScopeValue) bool {
	if registry == nil {
		return false
	}
	registry.markExecuted(k.key.name)
	fp, ruleFired, _ := registry.resolve(k.key.name, scope, true)
	if fp == nil {
		return ruleFired
	}
	typed, ok := fp.(*Failpoint[bool])
	if !ok {
		return false
	}
	on, _ := typed.execute(registry, scope, nil)
	return on
}

// Key identifies a failpoint that supplies a value of type T. Rules can fire Key[error].
type Key[T any] struct {
	name string
	// rules is true for a Key[error], whose executions consult the rules. It is set once, so no
	// execution needs reflection.
	rules bool
}

// NewKey declares a value key with the same name and description requirements as NewSwitch.
func NewKey[T any](name, desc string, opts ...KeyOption) Key[T] {
	declare(name, desc, reflect.TypeFor[T](), opts)
	return Key[T]{name: name, rules: reflect.TypeFor[T]() == errorType}
}

// Name returns the failpoint name.
func (k Key[T]) Name() string {
	return k.name
}

// Description returns the declared description or an empty string for an undeclared key.
func (k Key[T]) Description() string {
	return declaredDescription(k.name)
}

func (k Key[T]) String() string {
	return k.name
}

func (k Key[T]) anyKey() {}

// NewFailpoint returns a failpoint for the key, which is off.
func (k Key[T]) NewFailpoint() *Failpoint[T] {
	return &Failpoint[T]{name: k.name}
}

// Execute selects a registration as Trip does and returns a supplied value and true. Without a
// registration, Key[error] may return a rule's error. Otherwise it returns the zero value and false
// after any Block or Pause.
func (k Key[T]) Execute(registry *Registry, scope ...ScopeValue) (value T, ok bool) {
	return k.ExecuteWith(registry, nil, scope...)
}

// ExecuteWith is Execute with an argument for callbacks configured by CallWith.
func (k Key[T]) ExecuteWith(registry *Registry, arg any, scope ...ScopeValue) (value T, ok bool) {
	if registry == nil {
		return value, false
	}
	registry.markExecuted(k.name)
	fp, ruleFired, ruleErr := registry.resolve(k.name, scope, k.rules)
	if fp == nil {
		if ruleFired {
			// Only a Key[error] consults rules, so T is error.
			value, ok = any(ruleErr).(T)
			return value, ok
		}
		return value, false
	}
	typed, isTyped := fp.(*Failpoint[T])
	if !isTyped {
		return value, false
	}
	return typed.execute(registry, scope, arg)
}
