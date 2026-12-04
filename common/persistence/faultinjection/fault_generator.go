package faultinjection

import "go.temporal.io/server/common/persistence"

type (
	faultGenerator interface {
		// Generated wrappers pass nil for non-struct requests and enforce ScopedRequest for struct
		// requests.
		generate(methodName string, request persistence.ScopedRequest) *fault
	}
)
