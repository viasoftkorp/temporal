package failpoint

import (
	"fmt"
	"io"
)

// TraceTo writes stable CHAOS records for rules. New fields are appended and existing event and field
// meanings stay fixed. Drop counts include every event type. Write errors are ignored.
func TraceTo(w io.Writer) func(Event) {
	return func(e Event) {
		switch {
		case e.Kind == EventActivation:
			scopeMatch := scopeMatchField(e)
			_, _ = fmt.Fprintf(w, "CHAOS event=activation key=%q rule=%q active=%t%s\n", e.Name, e.Pattern, e.Active, scopeMatch)
		case e.Kind == EventFire && e.Rule:
			_, _ = fmt.Fprintf(w, "CHAOS event=fire key=%q scope=%q execution=%d action=%s rule=%q%s\n",
				e.Name, e.Scope, e.Execution, e.Action, e.Pattern, scopeMatchField(e))
		case e.Kind == EventDropped:
			_, _ = fmt.Fprintf(w, "CHAOS event=dropped count=%d\n", e.Dropped)
		default:
		}
	}
}

func scopeMatchField(e Event) string {
	if e.ScopeMatch == "" {
		return ""
	}
	return fmt.Sprintf(" scopematch=%q", e.ScopeMatch)
}
