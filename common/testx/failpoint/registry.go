package failpoint

import (
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
)

// registration is a failpoint and the executions that it applies to.
type registration struct {
	matcher Matcher
	entry   entry
	facade  any
}

// Registry manages failpoint instances.
// It provides thread-safe operations to register and query failpoints.
type Registry struct {
	mu sync.RWMutex
	// failpoints holds the registrations of each key name. A name has few registrations, so lookup
	// walks them.
	failpoints map[string][]registration
	// mayFire is true while a failpoint is registered. It is updated under mu, and read without it
	// by Get and lookup, so a lookup in an empty registry doesn't take the lock.
	mayFire atomic.Bool

	rulesMu sync.Mutex
	// rules holds the rules that SetRules set, nil when there are none. Executions read it without
	// a lock; SetRules replaces it whole.
	rules atomic.Pointer[ruleList]

	deriversMu sync.Mutex
	// Readers use immutable snapshots. Writers replace them under deriversMu.
	derivers atomic.Pointer[[]*deriverSet]

	// configured is set once a failpoint or a rule was set, and then stays set.
	configured atomic.Bool
	// Only the first execution of a name writes to this map, keeping repeated executions lock-free.
	executed syncMap[string, struct{}]
}

// NewRegistry creates a new failpoint registry for testing.
func NewRegistry() *Registry {
	return &Registry{
		failpoints: make(map[string][]registration),
	}
}

// Get retrieves the failpoint that is registered for key with exactly matcher. Returns nil if
// not found.
func (r *Registry) Get[F failpointFacade](key KeyOf[F], matcher Matcher) F {
	var none F
	if !r.mayFire.Load() {
		return none
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, reg := range r.failpoints[key.Name()] {
		if reg.matcher == matcher {
			if typed, ok := reg.facade.(F); ok {
				return typed
			}
			return none
		}
	}
	return none
}

// deriverSet is the derivers of one AddScopeDerivers call. Its pointer identifies the call for removal.
type deriverSet struct {
	derivers []Deriver
}

// AddScopeDerivers registers derivers and returns a function that removes them again. The function
// can be called more than once.
//
// The derivers run in the order given, so one that reads a dimension that another adds must come
// after it. AddScopeDerivers panics if one comes before such a deriver, unless the two are each
// other's reverse.
//
// A Lookup runs without the lock of the registry and must not block. Derivation only runs when it
// can change which failpoint or rule matches, and rules count an execution in the scope that its
// call site reported, not in the derived one.
func (r *Registry) AddScopeDerivers(derivers ...Deriver) (remove func()) {
	for i, d := range derivers {
		if d.Lookup == nil || d.From == d.To || d.From == (Dimension{}) {
			//nolint:forbidigo // an invalid deriver is a programming error
			panic("failpoint: a deriver needs a Lookup and two different dimensions")
		}
		for _, earlier := range derivers[:i] {
			if d.To == earlier.From && d.From != earlier.To {
				//nolint:forbidigo // derivers in the wrong order are a programming error
				panic("failpoint: a deriver must come before the derivers that read the pair it adds")
			}
		}
	}
	set := &deriverSet{derivers: derivers}
	r.updateDerivers(func(sets []*deriverSet) []*deriverSet { return append(sets, set) })
	return func() {
		r.updateDerivers(func(sets []*deriverSet) []*deriverSet {
			return slices.DeleteFunc(sets, func(o *deriverSet) bool { return o == set })
		})
	}
}

// updateDerivers replaces the list of derivers, so executions that read it need no lock.
func (r *Registry) updateDerivers(update func([]*deriverSet) []*deriverSet) {
	r.deriversMu.Lock()
	defer r.deriversMu.Unlock()
	var sets []*deriverSet
	if cur := r.derivers.Load(); cur != nil {
		sets = slices.Clone(*cur)
	}
	if sets = update(sets); len(sets) == 0 {
		r.derivers.Store(nil)
		return
	}
	r.derivers.Store(&sets)
}

func (r *Registry) deriveFunc() func(Scope) Scope {
	list := r.derivers.Load()
	if list == nil {
		return nil
	}
	return func(scope Scope) Scope {
		for _, set := range *list {
			for _, d := range set.derivers {
				scope = d.Derive(scope)
			}
		}
		return scope
	}
}

// lookup prefers the most specific match, then the earliest registration, even if disabled. It requests
// derivation only when another registration could win.
func (r *Registry) lookup(name string, scope Scope, canDerive bool) (_ entry, incomplete bool) {
	if !r.mayFire.Load() {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	var fallback, best entry
	bestPairs, missingPairs := 0, 0
	for _, reg := range r.failpoints[name] {
		pairs := reg.matcher.n
		switch {
		case reg.matcher.any():
			fallback = reg.entry
		case reg.matcher.matches(scope):
			if pairs > bestPairs {
				best, bestPairs = reg.entry, pairs
			}
		case canDerive && pairs > max(bestPairs, missingPairs) && reg.matcher.missingFrom(scope):
			missingPairs = pairs
		default:
		}
	}
	// A missing matcher tied with the best match was registered before it.
	incomplete = missingPairs > 0 && missingPairs >= bestPairs
	if best != nil {
		return best, incomplete
	}
	return fallback, incomplete
}

func (r *Registry) noteMisses(name string, scope Scope) {
	if !r.mayFire.Load() {
		return
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, reg := range r.failpoints[name] {
		reg.entry.misses().noteMiss(scope)
	}
}

// resolve returns the failpoint that applies to the execution of name in scope, which the caller
// executes. If none applies and rules is true, the first rule that matches decides instead, and
// ruleFired reports whether it fires.
func (r *Registry) resolve(name string, scope Scope, rules bool) (fp entry, ruleFired bool) {
	derive := r.deriveFunc()
	matchScope, derived := scope, false
	fp, incomplete := r.lookup(name, matchScope, derive != nil)
	if incomplete {
		// The hook runs without the lock of lookup. It gets a copy, so that the scope of the
		// call site doesn't escape on the path that doesn't derive.
		matchScope, derived = derive(slices.Clone(scope)), true
		fp, _ = r.lookup(name, matchScope, false)
	}
	if fp != nil {
		return fp, false
	}
	r.noteMisses(name, scope)
	if !rules {
		return nil, false
	}
	return nil, r.fireRule(name, scope, matchScope, derived, derive)
}

// Set registers fp for its key and matcher, replacing the failpoint registered for the same key
// and matcher, if any. A replaced failpoint is disabled, which releases the executions that it
// blocks or pauses. It panics if fp is nil or its key has an empty name.
func (r *Registry) Set[F failpointFacade](fp F, matcher Matcher) {
	// A typed nil pointer is a nil failpoint too.
	if v := reflect.ValueOf(fp); !v.IsValid() || v.IsNil() {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	e := engineOf(fp)
	if e == nil {
		//nolint:forbidigo // registering a nil failpoint is a programming error
		panic("failpoint: nil failpoint")
	}
	name := e.keyName()
	if name == "" {
		//nolint:forbidigo // registering a failpoint with an empty key name is a programming error
		panic("failpoint: empty key name")
	}
	var replaced entry
	r.mu.Lock()
	regs := r.failpoints[name]
	replacing := false
	for i := range regs {
		if regs[i].matcher == matcher {
			replaced, regs[i].entry, regs[i].facade = regs[i].entry, e, fp
			replacing = true
			break
		}
	}
	if !replacing {
		r.failpoints[name] = append(regs, registration{matcher: matcher, entry: e, facade: fp})
		r.mayFire.Store(true)
		r.configured.Store(true)
	}
	r.mu.Unlock()
	if replaced != nil && replaced != e {
		replaced.Disable()
	}
}

// Delete removes the failpoint registered for key and matcher, if any, and disables it, which
// releases the executions that it blocks or pauses.
func (r *Registry) Delete(key AnyKey, matcher Matcher) {
	var removed entry
	r.mu.Lock()
	regs := r.failpoints[key.Name()]
	for i := range regs {
		if regs[i].matcher == matcher {
			removed = regs[i].entry
			regs = append(regs[:i:i], regs[i+1:]...)
			break
		}
	}
	if len(regs) == 0 {
		delete(r.failpoints, key.Name())
	} else {
		r.failpoints[key.Name()] = regs
	}
	r.mayFire.Store(len(r.failpoints) > 0)
	r.mu.Unlock()
	if removed != nil {
		removed.Disable()
	}
}

// SetRules replaces the registry's rules and their seed. The registry consults the rules for a key
// only when no failpoint is registered for that key and scope, so a test's failpoint always wins
// over a rule.
//
// The first rule that matches the key and the scope decides, even if it did not activate the key. A
// rule with an ActivationProbability of 0 therefore keeps a key out of the rules after it.
//
// SetRules returns an error for a rule that an earlier rule always decides first, such as an exact
// key after a pattern that matches it, since it could never fire.
//
// SetRules changes nothing and returns an error if a rule is invalid: an empty key, a probability
// outside [0, 1], a key that is neither a pattern nor declared, or the same key and scope as
// another rule. A pattern that matches no key is valid. An empty RuleSet clears the rules.
//
// A rule equal to one in the previous list keeps its execution counters, unless the seed changes.
// Any other rule starts with fresh counters and fresh activation decisions.
func (r *Registry) SetRules(set RuleSet) error {
	if err := set.validate(); err != nil {
		return err
	}
	r.rulesMu.Lock()
	defer r.rulesMu.Unlock()
	prev := r.rules.Load()
	if len(set.Rules) > 0 {
		r.configured.Store(true)
	}
	switch {
	case len(set.Rules) == 0:
		r.rules.Store(nil)
	case !prev.sameAs(set):
		r.rules.Store(newRuleList(set, prev))
	default:
	}
	return nil
}

// ClearRules removes the rules if they are still those of set, and reports whether it did. An owner
// of rules uses it to remove its own, and leaves the rules that someone replaced them with.
func (r *Registry) ClearRules(set RuleSet) bool {
	r.rulesMu.Lock()
	defer r.rulesMu.Unlock()
	if !r.rules.Load().sameAs(set) {
		return false
	}
	r.rules.Store(nil)
	return true
}

// fireRule reports whether the first rule that matches the key name and the scope fires. The rules
// match matchScope. The first rule that could match by filling in missing dimensions derives it.
// The counter is selected by scope, whatever the derivation adds.
func (r *Registry) fireRule(name string, scope, matchScope Scope, derived bool, derive func(Scope) Scope) bool {
	list := r.rules.Load()
	// A zero Switch has no name, which a pattern would otherwise match.
	if list == nil || name == "" {
		return false
	}
	for _, c := range list.candidates(keyName(name)) {
		if !derived && derive != nil && c.rule.Scope.missingFrom(matchScope) {
			matchScope, derived = derive(slices.Clone(scope)), true
		}
		if c.rule.Scope.matches(matchScope) {
			return c.fire(list.seed, scope)
		}
	}
	return false
}

func (r *Registry) markExecuted(name string) {
	if _, ok := r.executed.load(name); !ok {
		r.executed.loadOrStore(name, struct{}{})
	}
}

// NeverExecuted lists declared keys this registry has never reached, by name. Reaching a key counts even
// when nothing fires.
func (r *Registry) NeverExecuted() []KeyInfo {
	var never []KeyInfo
	for _, k := range Keys() {
		if _, ok := r.executed.load(k.Name); !ok {
			never = append(never, k)
		}
	}
	return never
}

// Configured reports whether a failpoint or nonempty rule set has ever been installed.
func (r *Registry) Configured() bool {
	return r.configured.Load()
}
