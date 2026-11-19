package historydlq

import (
	"slices"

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

type ListEntriesRequest struct {
	Segment               SegmentRef
	InclusiveMaxMessageID int64
	PageSize              int
	NextPageToken         []byte
}

type EntryPage struct {
	Refs          []MessageRef
	NextPageToken []byte
}

type SegmentStats struct {
	PendingCount, LastMessageID int64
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

func validateListEntriesRequest(req ListEntriesRequest) error {
	if err := validateSegmentRef(req.Segment); err != nil {
		return err
	}
	if req.PageSize <= 0 || req.InclusiveMaxMessageID < 0 {
		return serviceerror.NewInvalidArgument("history DLQ requires a positive page size and nonnegative message bound")
	}
	return nil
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

// ListEntries returns pending references.
func (s *Segment) ListEntries(ctx chasm.Context, req ListEntriesRequest) (EntryPage, error) {
	if err := validateListEntriesRequest(req); err != nil {
		return EntryPage{}, err
	}
	cursor, err := decodeSegmentCursor(req)
	if err != nil {
		return EntryPage{}, err
	}
	if err := s.validateSegment(ctx, req.Segment); err != nil {
		return EntryPage{}, err
	}
	var messageIDs []int64
	for messageID := range s.Entries {
		if messageID <= req.InclusiveMaxMessageID && (cursor == nil || messageID > cursor.MessageID) {
			messageIDs = append(messageIDs, messageID)
		}
	}
	slices.Sort(messageIDs)
	var page EntryPage
	if len(messageIDs) > req.PageSize {
		messageIDs = messageIDs[:req.PageSize]
		page.NextPageToken = encodeSegmentCursor(req.Segment, messageIDs[len(messageIDs)-1])
	}
	for _, messageID := range messageIDs {
		ref, err := s.entryMetadata(ctx, messageID, s.Entries[messageID])
		if err != nil {
			s.logCorruptEntry(ctx, messageID, "ListEntries", err)
			return EntryPage{}, serviceerror.NewDataLossf("history DLQ message %d: %v", messageID, err)
		}
		page.Refs = append(page.Refs, ref)
	}
	return page, nil
}

func (s *Segment) DescribeSegment(ctx chasm.Context, ref SegmentRef) (SegmentStats, error) {
	if err := s.validateSegment(ctx, ref); err != nil {
		return SegmentStats{}, err
	}
	stats := SegmentStats{}
	for messageID, field := range s.Entries {
		stats.PendingCount++
		metadata, err := s.entryMetadata(ctx, messageID, field)
		if err != nil {
			s.logCorruptEntry(ctx, messageID, "DescribeSegment", err)
			continue
		}
		stats.LastMessageID = max(stats.LastMessageID, metadata.MessageID)
	}
	return stats, nil
}
