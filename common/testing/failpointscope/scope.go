// Package failpointscope holds what the server adds to the generic failpoint package: the
// dimensions along which its failpoints are scoped.
package failpointscope

import (
	"context"

	"go.temporal.io/server/common/namespace"
	"go.temporal.io/testx/failpoint"
	"go.uber.org/fx"
)

// The namespace of an execution, which a failpoint can match by ID or by name.
var (
	NamespaceID = failpoint.NewDimension("namespaceID")
	Namespace   = failpoint.NewDimension("namespace")
)

// RPCMethod is the full gRPC method name or the HTTP method and original escaped path,
// such as "POST /a%2Fb/c".
var RPCMethod = failpoint.NewDimension("rpcMethod")

// RuleDimensions are the dimensions a failpoint rule's scope can name. "namespace" limits a rule to
// executions in the namespace with that name. Call sites report it by name or, if they know only
// the ID, through the namespace cache.
var RuleDimensions = map[string]failpoint.Dimension{"namespace": Namespace, "rpcMethod": RPCMethod}

// Module adds the namespace derivers to the failpoint registry.
var Module = fx.Invoke(func(lc fx.Lifecycle, failpoints *failpoint.Registry, namespaces namespace.Registry) {
	if failpoints == nil {
		return
	}

	var remove func()
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			remove = failpoints.AddScopeDerivers(namespaceDerivers(namespaces)...)
			return nil
		},
		OnStop: func(context.Context) error {
			if remove != nil {
				remove()
			}
			return nil
		},
	})
})

// Scope returns the scope of an execution in a namespace. A call site that doesn't know the ID or
// the name passes it empty, and the scope leaves it out.
func Scope(id namespace.ID, name namespace.Name) failpoint.Scope {
	scope := make(failpoint.Scope, 0, 2)
	if id != "" {
		scope = append(scope, NamespaceID.Is(id))
	}
	if name != "" {
		scope = append(scope, Namespace.Is(name))
	}
	return scope
}

func namespaceDerivers(namespaces namespace.Registry) []failpoint.Deriver {
	inMemory := namespace.GetNamespaceOptions{DisableReadthrough: true}
	return []failpoint.Deriver{
		{From: NamespaceID, To: Namespace, Lookup: func(id string) (string, bool) {
			ns, err := namespaces.GetNamespaceByIDWithOptions(namespace.ID(id), inMemory)
			if err != nil {
				return "", false
			}
			return string(ns.Name()), true
		}},
		{From: Namespace, To: NamespaceID, Lookup: func(name string) (string, bool) {
			ns, err := namespaces.GetNamespaceWithOptions(namespace.Name(name), inMemory)
			if err != nil {
				return "", false
			}
			return string(ns.ID()), true
		}},
	}
}
