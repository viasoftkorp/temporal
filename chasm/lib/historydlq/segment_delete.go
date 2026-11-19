package historydlq

import (
	"slices"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
)

// MaxDeleteBatchSize limits the number of message IDs in one segment update.
const MaxDeleteBatchSize = 1000

type DeleteEntriesRequest struct {
	Segment    SegmentRef
	MessageIDs []int64
}

type DeleteEntriesResult struct {
	// AbsentMessageIDs lists the requested keys absent after the update.
	AbsentMessageIDs []int64
}

func validateDeleteEntriesRequest(req DeleteEntriesRequest) error {
	if err := validateSegmentRef(req.Segment); err != nil {
		return err
	}
	if len(req.MessageIDs) > MaxDeleteBatchSize {
		return serviceerror.NewInvalidArgument("history DLQ delete batch exceeds 1000 message IDs")
	}
	for _, messageID := range req.MessageIDs {
		if messageID < 0 {
			return serviceerror.NewInvalidArgument("history DLQ delete requires nonnegative message IDs")
		}
	}
	return nil
}

// DeleteEntries deletes selected entries in one update.
// Missing entries succeed. Invalid metadata on a selected entry aborts the update.
func (s *Segment) DeleteEntries(ctx chasm.MutableContext, req DeleteEntriesRequest) (DeleteEntriesResult, error) {
	if err := validateDeleteEntriesRequest(req); err != nil {
		return DeleteEntriesResult{}, err
	}
	if err := s.validateSegment(ctx, req.Segment); err != nil {
		return DeleteEntriesResult{}, err
	}
	result := DeleteEntriesResult{}
	messageIDs := slices.Clone(req.MessageIDs)
	slices.Sort(messageIDs)
	selectedIDs := make([]int64, 0, len(messageIDs))
	var reclaimedBytes int64
	for _, messageID := range slices.Compact(messageIDs) {
		field, present := s.Entries[messageID]
		if !present {
			result.AbsentMessageIDs = append(result.AbsentMessageIDs, messageID)
			continue
		}
		if _, err := s.entryMetadata(ctx, messageID, field); err != nil {
			s.logCorruptEntry(ctx, messageID, "DeleteEntries", err)
			return DeleteEntriesResult{}, err
		}
		selectedIDs = append(selectedIDs, messageID)
		result.AbsentMessageIDs = append(result.AbsentMessageIDs, messageID)
		reclaimedBytes += entryRetainedBytes(messageID, field.Get(ctx))
	}
	if len(selectedIDs) == 0 {
		return result, nil
	}
	for _, messageID := range selectedIDs {
		delete(s.Entries, messageID)
	}
	s.RetainedBytes -= reclaimedBytes
	s.MinMessageId = s.minimumAfterDelete(ctx)
	return result, nil
}

func (s *Segment) minimumAfterDelete(ctx chasm.Context) int64 {
	minimum := int64(-1)
	for messageID, field := range s.Entries {
		entry, _ := field.TryGet(ctx)
		if entry == nil || entry.GetMessageId() < 0 {
			err := serviceerror.NewDataLoss("history DLQ segment entry message ID is missing or invalid")
			s.logCorruptEntry(ctx, messageID, "DeleteEntries", err)
			// Unknown message IDs require a conservative lower bound.
			minimum = 0
			continue
		}
		if minimum < 0 || entry.GetMessageId() < minimum {
			minimum = entry.GetMessageId()
		}
	}
	return minimum
}
