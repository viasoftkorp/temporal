// Package httpfaults injects faults into HTTP client calls.
package httpfaults

import (
	"errors"
	"net/http"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
)

var (
	Request = failpoint.NewKey[error]("http.request",
		"Returns a transport error before an outbound HTTP call, skipping the call.")
	Response = failpoint.NewKey[error]("http.response",
		"Returns a transport error in place of an outbound HTTP call's result after it ran.")
)

// Result is the argument supplied to callbacks on Response.
type Result struct {
	Request  *http.Request
	Response *http.Response
	Err      error
}

// Wrapper applies failpoints to outbound HTTP calls.
type Wrapper struct {
	registry *failpoint.Registry
}

func NewWrapper(registry *failpoint.Registry) Wrapper {
	return Wrapper{registry: registry}
}

// Wrap applies faults before and after an HTTP call. A wrapper without a registry returns inner as is.
func (w Wrapper) Wrap(
	namespaceID namespace.ID,
	inner func(*http.Request) (*http.Response, error),
) func(*http.Request) (*http.Response, error) {
	if w.registry == nil {
		return inner
	}
	return func(req *http.Request) (*http.Response, error) {
		// Callback routing can rewrite the path. Both keys match the original path.
		scope := requestScope(namespaceID, req)
		if fault, _ := Request.ExecuteWith(w.registry, req, scope...); fault != nil {
			return nil, fault
		}

		resp, err := inner(req)

		result := Result{Request: req, Response: resp, Err: err}
		if fault, _ := Response.ExecuteWith(w.registry, result, scope...); fault != nil {
			// The caller no longer owns the discarded response body.
			if closeErr := closeResponse(resp); closeErr != nil {
				fault = errors.Join(fault, closeErr)
			}
			return nil, fault
		}
		return resp, err
	}
}

func requestScope(namespaceID namespace.ID, req *http.Request) failpoint.Scope {
	return append(failpointscope.Scope(namespaceID, ""), failpointscope.RPCMethod.Is(req.Method+" "+req.URL.EscapedPath()))
}

func closeResponse(resp *http.Response) error {
	if resp == nil || resp.Body == nil {
		return nil
	}
	return resp.Body.Close()
}
