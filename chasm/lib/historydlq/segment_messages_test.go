package historydlq

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/testing/protorequire"
)

func TestSegmentMinimumPendingMessageID(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	require.Equal(t, int64(-1), segment.GetMinMessageId())
	require.Equal(t, minMessageIDSearchAttribute.Value(-1), segment.SearchAttributes(ctx)[2])
	first, err := segment.Append(ctx, req)
	require.NoError(t, err)
	second, err := segment.Append(ctx, req)
	require.NoError(t, err)
	require.Equal(t, first.MessageRef.MessageID, segment.GetMinMessageId())
	require.Equal(t, minMessageIDSearchAttribute.Value(first.MessageRef.MessageID), segment.SearchAttributes(ctx)[2])
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx, first.MessageRef.Queue), first.MessageRef))
	require.Equal(t, second.MessageRef.MessageID, segment.GetMinMessageId())
	require.NoError(t, segment.DeleteEntry(ctx, testSegmentRef(ctx, second.MessageRef.Queue), second.MessageRef))
	require.Equal(t, int64(-1), segment.GetMinMessageId())
	require.Equal(t, minMessageIDSearchAttribute.Value(-1), segment.SearchAttributes(ctx)[2])
}

func TestSegmentReadMessagesBoundedPage(t *testing.T) {
	t.Parallel()
	segment, ctx, ref, refs := metadataFixture(t)
	req := ReadSegmentMessagesRequest{Segment: ref, PageSize: 1, InclusiveMaxMessageID: refs[1].MessageID}
	page, err := segment.ReadSegmentMessages(ctx, req)
	require.NoError(t, err)
	require.Len(t, page.Messages, 1)
	require.Equal(t, refs[0].MessageID, page.Messages[0].MessageID)
	protorequire.ProtoEqual(t, testEnqueueRequest().Task, page.Messages[0].Task)
	require.NotEmpty(t, page.NextPageToken)
	require.NoError(t, segment.DeleteEntry(ctx, ref, refs[0]))
	protorequire.ProtoEqual(t, testEnqueueRequest().Task, page.Messages[0].Task)
	req.NextPageToken = page.NextPageToken
	second, err := segment.ReadSegmentMessages(ctx, req)
	require.NoError(t, err)
	require.Len(t, second.Messages, 1)
	require.Equal(t, refs[1].MessageID, second.Messages[0].MessageID)
	require.Empty(t, second.NextPageToken)
	req.NextPageToken = nil
	req.InclusiveMaxMessageID = refs[0].MessageID - 1
	empty, err := segment.ReadSegmentMessages(ctx, req)
	require.NoError(t, err)
	require.Equal(t, MessagePage{}, empty)
}

func TestSegmentReadMessagesFailsOnMissingPayload(t *testing.T) {
	t.Parallel()
	segment, ctx, ref, refs := metadataFixture(t)
	segment.Entries[refs[0].MessageID].Get(ctx).Task = nil
	page, err := segment.ReadSegmentMessages(ctx, ReadSegmentMessagesRequest{Segment: ref, PageSize: 10, InclusiveMaxMessageID: refs[1].MessageID})
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
	require.Empty(t, page)
	require.Len(t, segment.Entries, 2)
}
