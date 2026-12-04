package httpfaults_test

import (
	"errors"
	"io"
	"net/http"
	"reflect"
	"testing"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/rpc/httpfaults"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
)

type wrapSuite struct {
	parallelsuite.Suite[*wrapSuite]
}

func TestWrapSuite(t *testing.T) {
	parallelsuite.Run(t, &wrapSuite{})
}

func (s *wrapSuite) request(path string) *http.Request {
	s.T().Helper()
	req, err := http.NewRequest(http.MethodPost, "http://example.com"+path, nil)
	s.NoError(err)
	return req
}

type trackingBody struct {
	io.Reader
	closed   bool
	closeErr error
}

func (b *trackingBody) Close() error {
	b.closed = true
	return b.closeErr
}

func (s *wrapSuite) TestNilRegistryReturnsNext() {
	next := func(*http.Request) (*http.Response, error) { return nil, nil }
	s.Equal(reflect.ValueOf(next).Pointer(), reflect.ValueOf(httpfaults.NewWrapper(nil).Wrap("", next)).Pointer())
}

func (s *wrapSuite) TestRequestFaultSkipsCall() {
	registry := failpoint.NewRegistry()
	wrapped := httpfaults.NewWrapper(registry).Wrap("", func(*http.Request) (*http.Response, error) {
		s.FailNow("the HTTP call ran")
		return nil, nil
	})
	injectedErr := errors.New("injected")
	req := s.request("/cb1")
	failpointtest.Inject(s.T(), registry, httpfaults.Request).CallWith(func(arg *http.Request) error {
		s.Same(req, arg)
		return injectedErr
	})

	resp, err := wrapped(req)
	s.ErrorIs(err, injectedErr)
	s.Nil(resp)
}

func (s *wrapSuite) TestResponseFaultClosesBodyAndReplacesResult() {
	registry := failpoint.NewRegistry()
	injectedErr := errors.New("injected")
	closeErr := errors.New("close")
	body := &trackingBody{closeErr: closeErr}
	original := &http.Response{StatusCode: http.StatusOK, Body: body}
	req := s.request("/cb1")
	wrapped := httpfaults.NewWrapper(registry).Wrap("", func(req *http.Request) (*http.Response, error) {
		req.URL.Path = "/routed"
		return original, nil
	})
	failpointtest.Inject(s.T(), registry, httpfaults.Response,
		failpointtest.Scoped(failpointscope.RPCMethod.Matches("POST /cb1"))).CallWith(func(result httpfaults.Result) error {
		s.Equal(httpfaults.Result{Request: req, Response: original}, result)
		return injectedErr
	})

	resp, err := wrapped(req)
	s.Nil(resp)
	s.ErrorIs(err, injectedErr)
	s.ErrorIs(err, closeErr)
	s.True(body.closed)
}

func (s *wrapSuite) TestScopedByNamespaceAndMethod() {
	for _, key := range []failpoint.Key[error]{httpfaults.Request, httpfaults.Response} {
		s.Run(key.Name(), func(s *wrapSuite) {
			registry := failpoint.NewRegistry()
			registry.AddScopeDerivers(failpoint.Deriver{
				From: failpointscope.NamespaceID, To: failpointscope.Namespace,
				Lookup: func(id string) (string, bool) { return id + "-name", true },
			})
			injectedErr := errors.New("injected")
			failpointtest.Inject(s.T(), registry, key, failpointtest.Scoped(
				failpointscope.Namespace.Matches("target-name").And(failpointscope.RPCMethod.Matches("POST /a%2Fb/c")),
			)).Return(injectedErr)
			original := &http.Response{StatusCode: http.StatusOK}
			next := func(*http.Request) (*http.Response, error) { return original, nil }
			wrapper := httpfaults.NewWrapper(registry)

			for _, tc := range []struct {
				name, namespace, path string
				want                  error
			}{
				{name: "matching scope", namespace: "target", path: "/a%2Fb/c", want: injectedErr},
				{name: "another namespace", namespace: "other", path: "/a%2Fb/c"},
				{name: "another escaped path", namespace: "target", path: "/a/b%2Fc"},
			} {
				s.Run(tc.name, func(s *wrapSuite) {
					resp, err := wrapper.Wrap(namespace.ID(tc.namespace), next)(s.request(tc.path))
					s.ErrorIs(err, tc.want)
					if tc.want == nil {
						s.Same(original, resp)
					}
				})
			}
		})
	}
}

func (s *wrapSuite) TestNoFailpointPreservesResult() {
	original := &http.Response{StatusCode: http.StatusOK}
	wrapped := httpfaults.NewWrapper(failpoint.NewRegistry()).Wrap("", func(*http.Request) (*http.Response, error) {
		return original, nil
	})
	resp, err := wrapped(s.request("/cb1"))
	s.NoError(err)
	s.Same(original, resp)
}
