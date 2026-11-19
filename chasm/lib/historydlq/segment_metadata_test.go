package historydlq

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
	historydlqpb "go.temporal.io/server/chasm/lib/historydlq/gen/historydlqpb/v1"
)

func metadataFixture(t *testing.T) (*Segment, *chasm.MockMutableContext, SegmentRef, []MessageRef) {
	t.Helper()
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	ctx := newSegmentContext(&now)
	req := testEnqueueRequest()
	segment, err := NewSegment(ctx, req.Queue)
	require.NoError(t, err)
	var refs []MessageRef
	for range 2 {
		result, err := segment.Append(ctx, req)
		require.NoError(t, err)
		refs = append(refs, result.MessageRef)
	}
	return segment, ctx, testSegmentRef(ctx, req.Queue), refs
}

func TestSegmentListMetadataOnly(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"existing", "deleted", "empty", "corrupt child", "corrupt key"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			segment, ctx, ref, refs := metadataFixture(t)
			for key, field := range segment.Entries {
				entry := field.Get(ctx)
				entry.Task = nil
				if key == refs[0].MessageID {
					switch name {
					case "corrupt child":
						segment.Entries[key] = chasm.Field[*historydlqpb.Entry]{}
					case "corrupt key":
						entry.MessageId += 100
					case "existing", "deleted", "empty":
					default:
						t.Fatalf("unknown test case: %s", name)
					}
				}
			}
			switch name {
			case "deleted":
				require.NoError(t, segment.DeleteEntry(ctx, ref, refs[0]))
				refs = refs[1:]
			case "empty":
				clear(segment.Entries)
				refs = nil
			case "existing", "corrupt child", "corrupt key":
			default:
				t.Fatalf("unknown test case: %s", name)
			}
			got, err := segment.ListEntries(ctx, ListEntriesRequest{Segment: ref, PageSize: 10, InclusiveMaxMessageID: math.MaxInt64})
			if name == "corrupt child" || name == "corrupt key" {
				require.ErrorAs(t, err, new(*serviceerror.DataLoss))
				require.ErrorContains(t, err, fmt.Sprint(refs[0].MessageID))
				require.Empty(t, got)
				require.Contains(t, segment.Entries, refs[0].MessageID)
				return
			}
			require.NoError(t, err)
			require.Equal(t, EntryPage{Refs: refs}, got)
		})
	}
}

func TestSegmentSummary(t *testing.T) {
	t.Parallel()
	for _, remaining := range []int{0, 1, 2} {
		t.Run(string(rune('0'+remaining)), func(t *testing.T) {
			t.Parallel()
			segment, ctx, ref, refs := metadataFixture(t)
			for _, r := range refs[remaining:] {
				require.NoError(t, segment.DeleteEntry(ctx, ref, r))
			}
			want := SegmentStats{PendingCount: int64(remaining)}
			if remaining > 0 {
				want.LastMessageID = refs[remaining-1].MessageID
			}
			got, err := segment.DescribeSegment(ctx, ref)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestSegmentPaginationCursor(t *testing.T) {
	t.Parallel()
	segment, ctx, ref, refs := metadataFixture(t)
	req := ListEntriesRequest{Segment: ref, PageSize: 1, InclusiveMaxMessageID: refs[1].MessageID}
	first, err := segment.ListEntries(ctx, req)
	require.NoError(t, err)
	require.Equal(t, refs[:1], first.Refs)
	require.NotEmpty(t, first.NextPageToken)
	var cursor segmentCursor
	require.NoError(t, json.Unmarshal(first.NextPageToken, &cursor))
	require.Equal(t, segmentCursor{
		Segment:   ref,
		MessageID: first.Refs[0].MessageID,
	}, cursor)
	newEntry, err := segment.Append(ctx, testEnqueueRequest())
	require.NoError(t, err)

	req.NextPageToken = first.NextPageToken
	req.PageSize = 10
	second, err := segment.ListEntries(ctx, req)
	require.NoError(t, err)
	require.Equal(t, EntryPage{Refs: refs[1:]}, second)

	req.InclusiveMaxMessageID = refs[0].MessageID - 1
	empty, err := segment.ListEntries(ctx, req)
	require.NoError(t, err)
	require.Equal(t, EntryPage{}, empty)

	req.InclusiveMaxMessageID = newEntry.MessageRef.MessageID
	widerPage, err := segment.ListEntries(ctx, req)
	require.NoError(t, err)
	require.Equal(t, EntryPage{Refs: []MessageRef{refs[1], newEntry.MessageRef}}, widerPage)
}

func TestSegmentListEntriesRejectsInvalidRequest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*ListEntriesRequest)
	}{
		{"wrong queue", func(req *ListEntriesRequest) { req.Segment.Queue.SourceCluster = "other-source" }},
		{"wrong business ID", func(req *ListEntriesRequest) { req.Segment.BusinessID = "other-business" }},
		{"wrong run ID", func(req *ListEntriesRequest) { req.Segment.RunID = "other-run" }},
		{"missing business ID", func(req *ListEntriesRequest) { req.Segment.BusinessID = "" }},
		{"missing run ID", func(req *ListEntriesRequest) { req.Segment.RunID = "" }},
		{"negative bound", func(req *ListEntriesRequest) { req.InclusiveMaxMessageID = -1 }},
		{"zero page size", func(req *ListEntriesRequest) { req.PageSize = 0 }},
		{"negative page size", func(req *ListEntriesRequest) { req.PageSize = -1 }},
		{"malformed token", func(req *ListEntriesRequest) { req.NextPageToken = []byte("bad") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			segment, ctx, ref, _ := metadataFixture(t)
			req := ListEntriesRequest{Segment: ref, PageSize: 1, InclusiveMaxMessageID: math.MaxInt64}
			tc.change(&req)
			page, err := segment.ListEntries(ctx, req)
			switch tc.name {
			case "wrong queue":
				require.ErrorAs(t, err, new(*serviceerror.FailedPrecondition))
			case "wrong business ID", "wrong run ID":
				require.ErrorAs(t, err, new(*serviceerror.NotFound))
			default:
				require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			}
			require.Equal(t, EntryPage{}, page)
		})
	}
}

func TestSegmentSummaryDropsDeletedMaximum(t *testing.T) {
	t.Parallel()
	segment, ctx, ref, refs := metadataFixture(t)
	for _, field := range segment.Entries {
		field.Get(ctx).Task = nil
	}
	stats, err := segment.DescribeSegment(ctx, ref)
	require.NoError(t, err)
	require.Equal(t, SegmentStats{PendingCount: 2, LastMessageID: refs[1].MessageID}, stats)
	require.NoError(t, segment.DeleteEntry(ctx, ref, refs[1]))
	stats, err = segment.DescribeSegment(ctx, ref)
	require.NoError(t, err)
	require.Equal(t, SegmentStats{PendingCount: 1, LastMessageID: refs[0].MessageID}, stats)
}

func TestSegmentListEntriesSortedAndDistinct(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		pageSize int
	}{
		{name: "single entry pages", pageSize: 1},
		{name: "two entry pages", pageSize: 2},
		{name: "one page", pageSize: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
			ctx := newSegmentContext(&now)
			req := testEnqueueRequest()
			segment, err := NewSegment(ctx, req.Queue)
			require.NoError(t, err)

			var want []MessageRef
			for range 4 {
				result, err := segment.Append(ctx, req)
				require.NoError(t, err)
				want = append(want, result.MessageRef)
			}

			request := ListEntriesRequest{
				Segment:               testSegmentRef(ctx, req.Queue),
				InclusiveMaxMessageID: math.MaxInt64,
				PageSize:              tc.pageSize,
			}
			var got []MessageRef
			for range len(want) {
				page, err := segment.ListEntries(ctx, request)
				require.NoError(t, err)
				got = append(got, page.Refs...)
				if len(page.NextPageToken) == 0 {
					break
				}
				request.NextPageToken = page.NextPageToken
			}
			require.Equal(t, want, got)
		})
	}
}
