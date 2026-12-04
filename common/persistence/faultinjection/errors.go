package faultinjection

// ExecuteAndTimeout requires running the store method before returning an error. Persistence failpoints
// run before the method.
var ruleErrorNames = []string{"ShardOwnershipLost", "DeadlineExceeded", "Timeout", "ResourceExhausted", "Unavailable"}

// RuleErrors returns the errors that a failpoint rule can name, by the names of the YAML config.
// Each call returns new errors.
func RuleErrors() map[string]error {
	errs := make(map[string]error, len(ruleErrorNames))
	for _, name := range ruleErrorNames {
		errs[name] = namedError(name, "fault injection error injected by a failpoint rule")
	}
	return errs
}
