package grpcfaults_test

import (
	"context"
	"errors"
	"testing"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/persistence/faultinjection"
	"go.temporal.io/server/common/rpc/grpcfaults"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"go.temporal.io/testx/failpoint/failpointtest"
	"go.temporal.io/testx/parallelsuite"
	"google.golang.org/grpc"
)

type interceptorSuite struct {
	parallelsuite.Suite[*interceptorSuite]
}

func TestInterceptorSuite(t *testing.T) {
	parallelsuite.Run(t, &interceptorSuite{})
}

func (s *interceptorSuite) TestNilRegistry() {
	s.Nil(grpcfaults.UnaryServerInterceptor(nil))
}

func (s *interceptorSuite) TestRequestFaultSkipsHandler() {
	registry := failpoint.NewRegistry()
	intercept := grpcfaults.UnaryServerInterceptor(registry)
	injectedErr := errors.New("injected")
	req := &workflowservice.StartWorkflowExecutionRequest{Namespace: "target"}
	failpointtest.Inject(s.T(), registry, grpcfaults.Request).CallWith(func(arg *workflowservice.StartWorkflowExecutionRequest) error {
		s.Same(req, arg)
		return injectedErr
	})

	resp, err := intercept(s.Context(), req, &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
		func(context.Context, any) (any, error) {
			s.FailNow("the handler ran")
			return nil, nil
		})
	s.ErrorIs(err, injectedErr)
	s.Nil(resp)
}

func (s *interceptorSuite) TestResponseFaultReplacesHandlerResult() {
	registry := failpoint.NewRegistry()
	intercept := grpcfaults.UnaryServerInterceptor(registry)
	handlerErr := errors.New("handler")
	injectedErr := errors.New("injected")
	failpointtest.Inject(s.T(), registry, grpcfaults.Response).CallWith(func(result grpcfaults.Result) error {
		s.Equal(grpcfaults.Result{Request: "request", Response: "response", Err: handlerErr}, result)
		return injectedErr
	})

	resp, err := intercept(s.Context(), "request", &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
		func(context.Context, any) (any, error) { return "response", handlerErr })
	s.ErrorIs(err, injectedErr)
	s.Nil(resp)
}

func (s *interceptorSuite) TestRuleScopedByNamespaceAndMethod() {
	for _, key := range []failpoint.Key[error]{grpcfaults.Request, grpcfaults.Response} {
		s.Run(key.Name(), func(s *interceptorSuite) {
			registry := failpoint.NewRegistry()
			intercept := grpcfaults.UnaryServerInterceptor(registry)
			catalog := faultinjection.RuleErrors()
			spec := failpoint.RuleSetSpec{Rules: []failpoint.RuleSpec{{
				Key:                   key.Name(),
				ActivationProbability: new(1.0),
				Scope:                 map[string]string{"namespace": "target", "rpcMethod": "/test.Service/Start"},
				Errors:                map[string]*float64{"Unavailable": new(1.0)},
			}}}
			rules, err := spec.Resolve(failpointscope.RuleDimensions, 0, catalog)
			s.NoError(err)
			s.NoError(registry.SetRules(rules))

			for _, tc := range []struct {
				name, namespace, method string
				want                    error
			}{
				{name: "matching scope", namespace: "target", method: "/test.Service/Start", want: catalog["Unavailable"]},
				{name: "another namespace", namespace: "other", method: "/test.Service/Start"},
				{name: "another method", namespace: "target", method: "/test.Service/Stop"},
			} {
				s.Run(tc.name, func(s *interceptorSuite) {
					req := &workflowservice.StartWorkflowExecutionRequest{Namespace: tc.namespace}
					resp, err := intercept(s.Context(), req, &grpc.UnaryServerInfo{FullMethod: tc.method},
						func(context.Context, any) (any, error) { return "response", nil })
					s.ErrorIs(err, tc.want)
					if tc.want == nil {
						s.Equal("response", resp)
					}
				})
			}
		})
	}
}

func (s *interceptorSuite) TestNoFailpointPreservesResult() {
	intercept := grpcfaults.UnaryServerInterceptor(failpoint.NewRegistry())
	handlerErr := errors.New("handler")
	resp, err := intercept(s.Context(), "request", &grpc.UnaryServerInfo{FullMethod: "/test.Service/Start"},
		func(context.Context, any) (any, error) { return "response", handlerErr })
	s.Equal("response", resp)
	s.Same(handlerErr, err)
}
