package historydlq

import (
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	historydlqpb "go.temporal.io/server/chasm/lib/historydlq/gen/historydlqpb/v1"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/primitives"
)

type SegmentRef struct {
	Queue             QueueKey
	BusinessID, RunID string
}

func (s *Segment) logCorruptEntry(ctx chasm.Context, messageID int64, operation string, err error) {
	ctx.Logger().Error("History DLQ message could not be processed and was retained", s.corruptEntryTags(ctx, messageID, operation, err)...)
	metrics.HistoryDLQCorruptEntry.With(ctx.MetricsHandler()).Record(1)
}

func (s *Segment) corruptEntryTags(ctx chasm.Context, messageID int64, operation string, err error) []tag.Tag {
	queue := s.GetQueue()
	tags := []tag.Tag{
		tag.TaskCategoryID(int(queue.GetTaskCategory())),
		tag.SourceCluster(queue.GetSourceCluster()),
		tag.TargetCluster(queue.GetTargetCluster()),
		tag.Int64("entry-key", messageID),
		tag.Operation(operation),
		tag.Error(err),
	}
	entry, _ := s.Entries[messageID].TryGet(ctx)
	if entry != nil && entry.GetMessageId() >= 0 {
		tags = append(tags, tag.DLQMessageID(entry.GetMessageId()))
	}
	return tags
}

func validateSegmentRef(ref SegmentRef) error {
	if ref.BusinessID == "" || ref.RunID == "" {
		return serviceerror.NewInvalidArgument("history DLQ requires an exact segment Business ID and Run ID")
	}
	return validateQueue(ref.Queue)
}

func (s *Segment) validateSegment(ctx chasm.Context, ref SegmentRef) error {
	if err := validateSegmentRef(ref); err != nil {
		return err
	}
	key := ctx.ExecutionKey()
	if key.NamespaceID != primitives.SystemNamespaceID || key.BusinessID != ref.BusinessID || key.RunID != ref.RunID {
		return serviceerror.NewNotFound("history DLQ segment not found")
	}
	if queueProtoToKey(s.GetQueue()) != ref.Queue {
		return serviceerror.NewFailedPrecondition("history DLQ reference does not match the segment queue")
	}
	return nil
}

func (s *Segment) entryMetadata(ctx chasm.Context, messageID int64, field chasm.Field[*historydlqpb.Entry]) (MessageRef, error) {
	entry, ok := field.TryGet(ctx)
	if !ok || entry == nil {
		return MessageRef{}, serviceerror.NewDataLoss("history DLQ segment entry metadata is missing or invalid")
	}
	if messageID < 0 || entry.GetMessageId() != messageID {
		return MessageRef{}, serviceerror.NewDataLoss("history DLQ segment entry metadata does not match its key")
	}
	return MessageRef{MessageID: messageID, Queue: queueProtoToKey(s.GetQueue())}, nil
}
