package historydlq

import "go.temporal.io/api/serviceerror"

func validateMessageRef(segment SegmentRef, ref MessageRef) error {
	if ref.Queue != segment.Queue {
		return serviceerror.NewFailedPrecondition("history DLQ reference does not match the segment queue")
	}
	if ref.MessageID < 0 {
		return serviceerror.NewInvalidArgument("history DLQ requires a nonnegative message ID")
	}
	return nil
}
