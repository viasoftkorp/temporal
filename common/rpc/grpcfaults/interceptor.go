package grpcfaults

import (
	"context"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/rpc/interceptor"
	"go.temporal.io/server/common/testing/failpointscope"
	"go.temporal.io/testx/failpoint"
	"google.golang.org/grpc"
)

var (
	Request = failpoint.NewKey[error]("grpc.request",
		"Returns an error before a unary gRPC handler runs, skipping the handler.")
	Response = failpoint.NewKey[error]("grpc.response",
		"Returns an error in place of a unary gRPC handler's result after it ran.")
)

// Result is the argument supplied to callbacks on Response.
type Result struct {
	Request  any
	Response any
	Err      error
}

// UnaryServerInterceptor returns a unary server interceptor that checks for
// failpoints before and after the handler. A nil registry needs no interceptor.
func UnaryServerInterceptor(registry *failpoint.Registry) grpc.UnaryServerInterceptor {
	if registry == nil {
		return nil
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if fault, _ := Request.ExecuteWith(registry, req, requestScope(req, info.FullMethod)...); fault != nil {
			return nil, fault
		}

		resp, err := handler(ctx, req)

		result := Result{Request: req, Response: resp, Err: err}
		if fault, _ := Response.ExecuteWith(registry, result, requestScope(req, info.FullMethod)...); fault != nil {
			return nil, fault
		}
		return resp, err
	}
}

func requestScope(req any, method string) failpoint.Scope {
	var id namespace.ID
	var name namespace.Name
	if request, ok := req.(interceptor.NamespaceIDGetter); ok {
		id = namespace.ID(request.GetNamespaceId())
	}
	if request, ok := req.(interceptor.NamespaceNameGetter); ok {
		name = namespace.Name(request.GetNamespace())
	}
	return append(failpointscope.Scope(id, name), failpointscope.RPCMethod.Is(method))
}
