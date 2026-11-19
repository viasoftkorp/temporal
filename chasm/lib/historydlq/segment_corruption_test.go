package historydlq

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	historydlqpb "go.temporal.io/server/chasm/lib/historydlq/gen/historydlqpb/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/testing/protorequire"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"
)

type corruptionTestContext struct {
	*chasm.MockMutableContext
	logger log.Logger
}

func (c corruptionTestContext) Logger() log.Logger { return c.logger }

func TestSegmentListEntriesFailsOnCorruptMetadata(t *testing.T) {
	t.Parallel()
	segment, ctx, refs, _ := deleteFixture(t)
	segmentRef := deleteRequest(testSegmentRef(ctx, refs[0].Queue)).Segment
	segment.Entries[refs[2].MessageID].Get(ctx).MessageId += 100
	beforeState := proto.Clone(segment.SegmentState)
	corruptState := proto.Clone(segment.Entries[refs[2].MessageID].Get(ctx))
	core, logs := observer.New(zap.ErrorLevel)
	observedCtx := corruptionTestContext{MockMutableContext: ctx, logger: log.NewZapLogger(zap.New(core))}
	handler := metricstest.NewCaptureHandler()
	capture := handler.StartCapture()
	t.Cleanup(func() { handler.StopCapture(capture) })
	ctx.HandleMetricsHandler = func() metrics.Handler { return handler }
	req := ListEntriesRequest{Segment: segmentRef, InclusiveMaxMessageID: math.MaxInt64, PageSize: 1}
	for _, want := range refs[:2] {
		page, err := segment.ListEntries(observedCtx, req)
		require.NoError(t, err)
		require.Equal(t, []MessageRef{want}, page.Refs)
		require.NotEmpty(t, page.NextPageToken)
		req.NextPageToken = page.NextPageToken
	}
	page, err := segment.ListEntries(observedCtx, req)
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
	require.ErrorContains(t, err, fmt.Sprint(refs[2].MessageID))
	require.Empty(t, page)
	stats, err := segment.DescribeSegment(observedCtx, segmentRef)
	require.NoError(t, err)
	require.Equal(t, SegmentStats{
		PendingCount: 3, LastMessageID: refs[1].MessageID,
	}, stats)
	require.Len(t, logs.All(), 2)
	for _, entry := range logs.All() {
		require.Equal(t, refs[2].MessageID, entry.ContextMap()["entry-key"])
		require.Equal(t, refs[2].MessageID+100, entry.ContextMap()["dlq-message-id"])
		require.EqualValues(t, segmentRef.Queue.CategoryID, entry.ContextMap()["queue-task-category-id"])
		require.Equal(t, segmentRef.Queue.SourceCluster, entry.ContextMap()["xdc-source-cluster"])
		require.Equal(t, segmentRef.Queue.TargetCluster, entry.ContextMap()["xdc-target-cluster"])
		require.NotEmpty(t, entry.ContextMap()["operation"])
		require.NotEmpty(t, entry.ContextMap()["error"])
	}
	recordings := capture.SnapshotMetric(metrics.HistoryDLQCorruptEntry.Name())
	require.Len(t, recordings, 2)
	for _, recording := range recordings {
		require.Equal(t, int64(1), recording.Value)
		require.Empty(t, recording.Tags)
	}
	protorequire.ProtoEqual(t, beforeState, segment.SegmentState)
	protorequire.ProtoEqual(t, corruptState, segment.Entries[refs[2].MessageID].Get(ctx))
}

func TestDeleteEntriesCorruptMetadataAbortsBatch(t *testing.T) {
	t.Parallel()
	for _, corruption := range []string{"missing child", "key mismatch", "invalid message ID"} {
		t.Run(corruption, func(t *testing.T) {
			t.Parallel()
			segment, ctx, refs, _ := deleteFixture(t)
			corruptID := refs[2].MessageID
			entry := segment.Entries[corruptID].Get(ctx)

			switch corruption {
			case "missing child":
				segment.Entries[corruptID] = chasm.Field[*historydlqpb.Entry]{}
			case "key mismatch":
				entry.MessageId += 100
			case "invalid message ID":
				entry.MessageId = -1
			default:
				t.Fatalf("unknown corruption: %s", corruption)
			}
			beforeEntries := maps.Clone(segment.Entries)
			beforeState := proto.Clone(segment.SegmentState)
			request := deleteRequest(testSegmentRef(ctx, refs[0].Queue), refs[0].MessageID, corruptID, refs[1].MessageID)
			for range 2 {
				result, err := segment.DeleteEntries(ctx, request)
				require.ErrorAs(t, err, new(*serviceerror.DataLoss))
				require.Empty(t, result)
				require.Equal(t, beforeEntries, segment.Entries)
				protorequire.ProtoEqual(t, beforeState, segment.SegmentState)
			}
		})
	}
}

func TestDeleteEntriesMinimumIncludesCorruptEntries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		corruptOffset int64
		minimumOffset int64
	}{
		{name: "corrupt below healthy", corruptOffset: -1, minimumOffset: -1},
		{name: "corrupt above healthy", corruptOffset: 5, minimumOffset: 0},
		{name: "corrupt tied with healthy", corruptOffset: 0, minimumOffset: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			segment, ctx, refs, _ := deleteFixture(t)
			healthyID := refs[1].MessageID
			segment.Entries[refs[2].MessageID].Get(ctx).MessageId = healthyID + tc.corruptOffset
			result, err := segment.DeleteEntries(ctx, deleteRequest(testSegmentRef(ctx, refs[0].Queue), refs[0].MessageID))
			require.NoError(t, err)
			require.Equal(t, DeleteEntriesResult{AbsentMessageIDs: []int64{refs[0].MessageID}}, result)
			require.Equal(t, healthyID+tc.minimumOffset, segment.GetMinMessageId())
			require.Contains(t, segment.Entries, refs[1].MessageID)
			require.Contains(t, segment.Entries, refs[2].MessageID)
		})
	}
}

func TestDeleteEntriesWithCorruptUnselectedEntry(t *testing.T) {
	t.Parallel()
	segment, ctx, refs, _ := deleteFixture(t)
	segment.Entries[refs[2].MessageID] = chasm.Field[*historydlqpb.Entry]{}
	result, err := segment.DeleteEntries(ctx, deleteRequest(testSegmentRef(ctx, refs[0].Queue), refs[0].MessageID, refs[1].MessageID))
	require.NoError(t, err)
	absentIDs := []int64{refs[0].MessageID, refs[1].MessageID}
	slices.Sort(absentIDs)
	require.Equal(t, DeleteEntriesResult{AbsentMessageIDs: absentIDs}, result)
	require.Equal(t, chasm.Map[int64, *historydlqpb.Entry]{refs[2].MessageID: {}}, segment.Entries)
	require.Equal(t, int64(0), segment.GetMinMessageId())
}

func TestDeleteEntriesLogsCorruptEntryOnce(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		corruptIndex int
		selected     bool
	}{
		{name: "corrupt key after healthy keys", corruptIndex: 2, selected: true},
		{name: "corrupt key retained", corruptIndex: 2},
		{name: "corrupt key first", corruptIndex: 0, selected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			segment, ctx, refs, _ := deleteFixture(t)
			corruptID := refs[tc.corruptIndex].MessageID
			segment.Entries[corruptID] = chasm.Field[*historydlqpb.Entry]{}
			request := deleteRequest(testSegmentRef(ctx, refs[0].Queue))

			if tc.selected {
				request.MessageIDs = append(request.MessageIDs, corruptID, corruptID)
			}
			if tc.corruptIndex == 2 {
				request.MessageIDs = append(request.MessageIDs, refs[0].MessageID, refs[1].MessageID)
			}
			core, logs := observer.New(zap.ErrorLevel)
			observedCtx := corruptionTestContext{MockMutableContext: ctx, logger: log.NewZapLogger(zap.New(core))}
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			t.Cleanup(func() { handler.StopCapture(capture) })
			ctx.HandleMetricsHandler = func() metrics.Handler { return handler }
			_, err := segment.DeleteEntries(observedCtx, request)
			if tc.selected {
				require.ErrorAs(t, err, new(*serviceerror.DataLoss))
			} else {
				require.NoError(t, err)
			}
			require.Len(t, logs.All(), 1)
			require.Equal(t, corruptID, logs.All()[0].ContextMap()["entry-key"])
			require.NotContains(t, logs.All()[0].ContextMap(), "dlq-message-id")
			require.EqualValues(t, request.Segment.Queue.CategoryID, logs.All()[0].ContextMap()["queue-task-category-id"])
			require.Equal(t, request.Segment.Queue.SourceCluster, logs.All()[0].ContextMap()["xdc-source-cluster"])
			require.Equal(t, request.Segment.Queue.TargetCluster, logs.All()[0].ContextMap()["xdc-target-cluster"])
			recordings := capture.SnapshotMetric(metrics.HistoryDLQCorruptEntry.Name())
			require.Equal(t, []*metricstest.CapturedRecording{{
				Value: int64(1), Tags: map[string]string{},
			}}, recordings)
		})
	}
}

func TestSegmentReadFailsOnCorruptPayload(t *testing.T) {
	t.Parallel()
	segment, ctx, segmentRef, refs := metadataFixture(t)
	segment.Entries[refs[0].MessageID].Get(ctx).Task = nil
	core, logs := observer.New(zap.ErrorLevel)
	observedCtx := corruptionTestContext{MockMutableContext: ctx, logger: log.NewZapLogger(zap.New(core))}
	req := ReadSegmentMessagesRequest{Segment: segmentRef, InclusiveMaxMessageID: math.MaxInt64, PageSize: 1}
	page, err := segment.ReadSegmentMessages(observedCtx, req)
	require.ErrorAs(t, err, new(*serviceerror.DataLoss))
	require.Empty(t, page)
	require.Len(t, segment.Entries, 2)
	require.Len(t, logs.All(), 1)
	require.Equal(t, refs[0].MessageID, logs.All()[0].ContextMap()["dlq-message-id"])
	require.Equal(t, "ReadSegmentMessages", logs.All()[0].ContextMap()["operation"])
}
