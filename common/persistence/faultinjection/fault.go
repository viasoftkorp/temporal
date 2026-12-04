package faultinjection

import (
	"context"
	"fmt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/persistence"
)

type (
	fault struct {
		err error
		// execOp indicates whether the operation should be executed before returning the error.
		execOp bool
		// How often this fault should be injected. 0.0 means never, 1.0 means always.
		rate float64
	}
)

func newFaultFromError(err error, rate float64) fault {
	return fault{
		err:  err,
		rate: rate,
	}
}

// newFault returns an error based on the provided name. If the name is not recognized, then this method will
// panic.
func newFault(errName string, errRate float64, methodName string) fault {
	header := fmt.Sprintf("fault injection error at %s with %.2f rate", methodName, errRate)
	err := namedError(errName, header)
	if err == nil {
		//nolint:forbidigo // a configuration error
		panic(fmt.Sprintf("unsupported error type: %v", errName))
	}
	f := newFaultFromError(err, errRate)
	// ExecuteAndTimeout models a successful store operation whose caller sees a timeout.
	f.execOp = errName == "ExecuteAndTimeout"
	return f
}

func namedError(errName, header string) error {
	switch errName {
	case "ShardOwnershipLost":
		return &persistence.ShardOwnershipLostError{Msg: fmt.Sprintf("%s: persistence.ShardOwnershipLostError", header)}
	case "DeadlineExceeded":
		// Real persistence store never returns context.DeadlineExceeded error. It returns persistence.TimeoutError instead.
		// Therefor "DeadlineExceeded" shouldn't be used with fault injection. Use "Timeout" instead.
		return fmt.Errorf("%s: %w", header, context.DeadlineExceeded)
	case "Timeout", "ExecuteAndTimeout":
		return &persistence.TimeoutError{Msg: fmt.Sprintf("%s: persistence.TimeoutError", header)}
	case "ResourceExhausted":
		return &serviceerror.ResourceExhausted{
			Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
			Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_SYSTEM,
			Message: fmt.Sprintf("%s: serviceerror.ResourceExhausted", header),
		}
	case "Unavailable":
		return serviceerror.NewUnavailablef("%s: serviceerror.Unavailable", header)
	default:
		return nil
	}
}

func (f *fault) inject(op func() error) error {
	if f == nil {
		return op()
	}
	if f.execOp {
		err := op()
		if err != nil {
			return err
		}
	}
	return f.err
}
