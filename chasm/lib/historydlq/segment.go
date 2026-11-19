package historydlq

import (
	"strconv"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	historydlqpb "go.temporal.io/server/chasm/lib/historydlq/gen/historydlqpb/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	// Reserve headroom under the default 8 MiB mutable-state limit.
	segmentRetainedBytesLimit    int64 = 4 << 20
	segmentWarningBytesThreshold int64 = 3 << 20
	// Covers framework node metadata and paths.
	segmentNodeReserve int64 = 1024
)

type Segment struct {
	chasm.UnimplementedComponent
	*historydlqpb.SegmentState
	Entries    chasm.Map[int64, *historydlqpb.Entry]
	Visibility chasm.Field[*chasm.Visibility]
}

type MessageRef struct {
	MessageID int64
	Queue     QueueKey
}

type appendResult struct {
	MessageRef              MessageRef
	CrossedWarningThreshold bool
}

var (
	entryNotFoundErr         = serviceerror.NewNotFound("history DLQ segment entry not found")
	segmentBudgetExceededErr = &serviceerror.ResourceExhausted{
		Cause:   enumspb.RESOURCE_EXHAUSTED_CAUSE_SYSTEM_OVERLOADED,
		Scope:   enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE,
		Message: "history DLQ segment storage budget exceeded",
	}
	_ chasm.RootComponent                      = (*Segment)(nil)
	_ chasm.VisibilitySearchAttributesProvider = (*Segment)(nil)
	_ chasm.VisibilityMemoProvider             = (*Segment)(nil)
)

func NewSegment(ctx chasm.MutableContext, queue QueueKey) (*Segment, error) {
	if ctx.ExecutionKey().NamespaceID != primitives.SystemNamespaceID {
		return nil, serviceerror.NewInvalidArgument("history DLQ segments require the temporal-system namespace")
	}
	if err := validateQueue(queue); err != nil {
		return nil, err
	}
	state := &historydlqpb.SegmentState{
		Queue:         queueKeyToProto(queue),
		MinMessageId:  -1,
		NextMessageId: firstMessageID,
	}
	state.RetainedBytes = int64(proto.Size(state)) + segmentNodeReserve
	if state.RetainedBytes > segmentRetainedBytesLimit {
		return nil, segmentBudgetExceededErr
	}
	return &Segment{
		SegmentState: state,
		Entries:      make(chasm.Map[int64, *historydlqpb.Entry]),
		Visibility:   chasm.NewComponentField(ctx, chasm.NewVisibility(ctx)),
	}, nil
}

func (s *Segment) Append(ctx chasm.MutableContext, req EnqueueRequest) (appendResult, error) {
	if ctx.ExecutionKey().NamespaceID != primitives.SystemNamespaceID {
		return appendResult{}, serviceerror.NewInvalidArgument("history DLQ segments require the temporal-system namespace")
	}
	if queueProtoToKey(s.GetQueue()) != req.Queue {
		return appendResult{}, serviceerror.NewInvalidArgument("history DLQ entry does not belong to this segment")
	}
	if int64(proto.Size(req.Task)) > segmentRetainedBytesLimit-s.GetRetainedBytes() {
		return appendResult{}, segmentBudgetExceededErr
	}
	messageID := s.GetNextMessageId()
	entry, err := newEntry(req, messageID)
	if err != nil {
		return appendResult{}, err
	}
	entryBytes := entryRetainedBytes(messageID, entry)
	if entryBytes > segmentRetainedBytesLimit-s.GetRetainedBytes() {
		return appendResult{}, segmentBudgetExceededErr
	}
	s.Entries[messageID] = chasm.NewDataField(ctx, entry)
	s.NextMessageId++
	if s.GetMinMessageId() < 0 {
		s.MinMessageId = messageID
	}
	previousRetainedBytes := s.GetRetainedBytes()
	s.RetainedBytes += entryBytes
	return appendResult{
		MessageRef:              MessageRef{MessageID: messageID, Queue: req.Queue},
		CrossedWarningThreshold: previousRetainedBytes < segmentWarningBytesThreshold && s.GetRetainedBytes() >= segmentWarningBytesThreshold,
	}, nil
}

// entryRetainedBytes returns the bytes an entry counts against the segment budget.
func entryRetainedBytes(messageID int64, entry *historydlqpb.Entry) int64 {
	// CHASM stores numeric map keys as decimal path components.
	var pathKey [20]byte
	keyBytes := strconv.AppendInt(pathKey[:0], messageID, 10)
	return int64(proto.Size(entry)+len(keyBytes)) + segmentNodeReserve
}

func (s *Segment) ReadEntry(ctx chasm.Context, segment SegmentRef, ref MessageRef) (StoredMessage, error) {
	if err := s.validateSegment(ctx, segment); err != nil {
		return StoredMessage{}, err
	}
	if err := validateMessageRef(segment, ref); err != nil {
		return StoredMessage{}, err
	}
	entryField, ok := s.Entries[ref.MessageID]
	if !ok {
		return StoredMessage{}, entryNotFoundErr
	}
	entry, ok := entryField.TryGet(ctx)
	if !ok || entry == nil {
		return StoredMessage{}, serviceerror.NewDataLoss("history DLQ segment entry is missing")
	}
	if entry.GetMessageId() != ref.MessageID {
		return StoredMessage{}, serviceerror.NewFailedPrecondition("history DLQ reference does not match the stored entry")
	}
	return entryToStoredMessage(entry)
}

// DeleteEntry deletes an entry and its payload. Missing entries succeed.
func (s *Segment) DeleteEntry(ctx chasm.MutableContext, segment SegmentRef, ref MessageRef) error {
	if err := validateMessageRef(segment, ref); err != nil {
		return err
	}
	_, err := s.DeleteEntries(ctx, DeleteEntriesRequest{
		Segment: segment, MessageIDs: []int64{ref.MessageID},
	})
	return err
}

func (s *Segment) LifecycleState(chasm.Context) chasm.LifecycleState {
	// TODO: Evaluate segment closure after the full feature release.
	return chasm.LifecycleStateRunning
}

func (s *Segment) Terminate(chasm.MutableContext, chasm.TerminateComponentRequest) (chasm.TerminateComponentResponse, error) {
	return chasm.TerminateComponentResponse{}, serviceerror.NewFailedPrecondition("history DLQ segments do not support termination")
}

func (s *Segment) ContextMetadata(chasm.Context) map[string]string { return nil }

func (s *Segment) SearchAttributes(chasm.Context) []chasm.SearchAttributeKeyValue {
	queue := s.GetQueue()
	return []chasm.SearchAttributeKeyValue{
		categorySearchAttribute.Value(int64(queue.GetTaskCategory())),
		sourceSearchAttribute.Value(queue.GetSourceCluster()),
		minMessageIDSearchAttribute.Value(s.GetMinMessageId()),
	}
}

func (s *Segment) Memo(chasm.Context) proto.Message { return &emptypb.Empty{} }
