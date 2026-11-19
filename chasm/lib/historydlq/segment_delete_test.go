package historydlq

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	historydlqpb "go.temporal.io/server/chasm/lib/historydlq/gen/historydlqpb/v1"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/proto"
)

func deleteFixture(t *testing.T) (*Segment, *chasm.MockMutableContext, []MessageRef, int64) {
	t.Helper()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	emptyBytes := segment.GetRetainedBytes()
	var refs []MessageRef
	for range 3 {
		result, err := segment.Append(ctx, req)
		require.NoError(t, err)
		refs = append(refs, result.MessageRef)
	}
	return segment, ctx, refs, emptyBytes
}

func deleteRequest(ref SegmentRef, messageIDs ...int64) DeleteEntriesRequest {
	return DeleteEntriesRequest{
		Segment:    ref,
		MessageIDs: messageIDs,
	}
}

func TestDeleteEntriesBatch(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                string
		selected, remaining []int
		duplicate, absent   bool
	}{
		{name: "empty", remaining: []int{0, 1, 2}},
		{name: "absent", remaining: []int{0, 1, 2}, absent: true},
		{name: "nonminimum", selected: []int{2}, remaining: []int{0, 1}},
		{name: "minimum", selected: []int{0}, remaining: []int{1, 2}},
		{name: "two lowest", selected: []int{0, 1}, remaining: []int{2}},
		{name: "duplicates and absent", selected: []int{0, 1}, remaining: []int{2}, duplicate: true, absent: true},
		{name: "all", selected: []int{0, 1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			segment, ctx, refs, emptyBytes := deleteFixture(t)
			request := deleteRequest(testSegmentRef(ctx, refs[0].Queue))
			for _, index := range tc.selected {
				request.MessageIDs = append(request.MessageIDs, refs[index].MessageID)
			}
			if tc.duplicate {
				request.MessageIDs = append(request.MessageIDs, request.MessageIDs...)
			}
			if tc.absent {
				request.MessageIDs = append(request.MessageIDs, 100_000_000)
			}
			expectedBytes := emptyBytes
			var expectedKeys []int64
			expectedMinimum := int64(-1)
			for _, index := range tc.remaining {
				ref := refs[index]
				entry := segment.Entries[ref.MessageID].Get(ctx)
				expectedBytes += entryRetainedBytes(ref.MessageID, entry)
				expectedKeys = append(expectedKeys, ref.MessageID)
				if expectedMinimum < 0 || ref.MessageID < expectedMinimum {
					expectedMinimum = ref.MessageID
				}
			}
			result, err := segment.DeleteEntries(ctx, request)
			require.NoError(t, err)
			expectedAbsentKeys := slices.Clone(request.MessageIDs)
			slices.Sort(expectedAbsentKeys)
			expectedAbsentKeys = slices.Compact(expectedAbsentKeys)
			require.Equal(t, DeleteEntriesResult{AbsentMessageIDs: expectedAbsentKeys}, result)
			var actualKeys []int64
			for key := range segment.Entries {
				actualKeys = append(actualKeys, key)
			}
			require.ElementsMatch(t, expectedKeys, actualKeys)
			require.Equal(t, expectedBytes, segment.GetRetainedBytes())
			require.Equal(t, expectedMinimum, segment.GetMinMessageId())
			require.Equal(t, minMessageIDSearchAttribute.Value(expectedMinimum), segment.SearchAttributes(ctx)[2])
			retry, err := segment.DeleteEntries(ctx, request)
			require.NoError(t, err)
			require.Equal(t, result, retry)
			require.Equal(t, expectedBytes, segment.GetRetainedBytes())
		})
	}
}

func TestDeleteEntriesMinimum(t *testing.T) {
	t.Parallel()
	segment, ctx, refs, emptyBytes := deleteFixture(t)
	_, err := segment.DeleteEntries(ctx, deleteRequest(testSegmentRef(ctx, refs[0].Queue), refs[0].MessageID, refs[1].MessageID))
	require.NoError(t, err)
	require.Equal(t, refs[2].MessageID, segment.GetMinMessageId())
	_, err = segment.DeleteEntries(ctx, deleteRequest(testSegmentRef(ctx, refs[2].Queue), refs[2].MessageID))
	require.NoError(t, err)
	require.Equal(t, int64(-1), segment.GetMinMessageId())
	require.Equal(t, emptyBytes, segment.GetRetainedBytes())
}

func TestDeleteEntriesInvalidBatchIsAtomic(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"negative message ID", "too many keys", "wrong run", "wrong business", "wrong queue"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			segment, ctx, refs, _ := deleteFixture(t)
			request := deleteRequest(testSegmentRef(ctx, refs[0].Queue), refs[0].MessageID, refs[1].MessageID)
			switch kind {
			case "negative message ID":
				request.MessageIDs = append(request.MessageIDs, -1)
			case "too many keys":
				for len(request.MessageIDs) <= 1000 {
					request.MessageIDs = append(request.MessageIDs, refs[0].MessageID)
				}

			case "wrong run":
				request.Segment.RunID = "different"
			case "wrong business":
				request.Segment.BusinessID = "different"
			case "wrong queue":
				request.Segment.Queue.SourceCluster = "different"
			default:
				t.Fatalf("unknown test case: %s", kind)
			}
			beforeState := proto.Clone(segment.SegmentState)
			beforeEntries := make(chasm.Map[int64, *historydlqpb.Entry], len(segment.Entries))
			beforePayloads := make(map[int64]*historydlqpb.Entry, len(segment.Entries))
			for key, field := range segment.Entries {
				beforeEntries[key] = field
				if entry, ok := field.TryGet(ctx); ok {
					beforePayloads[key] = proto.Clone(entry).(*historydlqpb.Entry)
				}
			}
			result, err := segment.DeleteEntries(ctx, request)
			require.Equal(t, DeleteEntriesResult{}, result)
			switch kind {
			case "wrong run", "wrong business":
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
			case "wrong queue":
				require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
			default:
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			}
			protorequire.ProtoEqual(t, beforeState, segment.SegmentState)
			require.Equal(t, beforeEntries, segment.Entries)
			for key, want := range beforePayloads {
				protorequire.ProtoEqual(t, want, segment.Entries[key].Get(ctx))
			}
		})
	}
}

func TestDeleteEntriesBatchLimit(t *testing.T) {
	t.Parallel()
	segment, ctx, refs, _ := deleteFixture(t)
	request := deleteRequest(testSegmentRef(ctx, refs[0].Queue))
	for range 1000 {
		request.MessageIDs = append(request.MessageIDs, 100_000_000)
	}
	_, err := segment.DeleteEntries(ctx, request)
	require.NoError(t, err)
	request.MessageIDs = append(request.MessageIDs, 100_000_001)
	_, err = segment.DeleteEntries(ctx, request)
	require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
}
