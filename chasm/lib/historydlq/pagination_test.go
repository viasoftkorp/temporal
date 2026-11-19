package historydlq

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
)

func testCursorRequest() ListEntriesRequest {
	return ListEntriesRequest{
		Segment:               SegmentRef{Queue: testEnqueueRequest().Queue, BusinessID: "segment-business", RunID: "segment-run"},
		PageSize:              1,
		InclusiveMaxMessageID: 10,
	}
}

func TestSegmentCursorRejectsMalformedEnvelopes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		field  string
		value  json.RawMessage
		suffix string
	}{
		{name: "legacy version", field: "Version", value: json.RawMessage(`1`)},
		{name: "legacy bound", field: "Bound", value: json.RawMessage(`10`)},
		{name: "legacy entry key", field: "EntryKey", value: json.RawMessage(`"5"`)},
		{name: "unknown field", field: "Unknown", value: json.RawMessage(`true`)},
		{name: "missing message ID", field: "MessageID"},
		{name: "null message ID", field: "MessageID", value: json.RawMessage(`null`)},
		{name: "negative message ID", field: "MessageID", value: json.RawMessage(`-1`)},
		{name: "missing segment", field: "Segment"},
		{name: "trailing object", suffix: ` {}`},
		{name: "trailing garbage", suffix: ` invalid`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := testCursorRequest()
			req.NextPageToken = encodeSegmentCursor(req.Segment, 5)
			_, err := decodeSegmentCursor(req)
			require.NoError(t, err)
			var envelope map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(req.NextPageToken, &envelope))
			if tc.field != "" {
				if tc.value == nil {
					delete(envelope, tc.field)
				} else {
					envelope[tc.field] = tc.value
				}
			}
			req.NextPageToken, err = json.Marshal(envelope)
			require.NoError(t, err)
			req.NextPageToken = append(req.NextPageToken, tc.suffix...)
			cursor, err := decodeSegmentCursor(req)
			require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			require.Nil(t, cursor)
		})
	}
}

func TestSegmentCursorBindsIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*ListEntriesRequest)
	}{
		{"queue", func(req *ListEntriesRequest) { req.Segment.Queue.SourceCluster = "other-source" }},
		{"business ID", func(req *ListEntriesRequest) { req.Segment.BusinessID = "other-business" }},
		{"run ID", func(req *ListEntriesRequest) { req.Segment.RunID = "other-run" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := testCursorRequest()
			req.NextPageToken = encodeSegmentCursor(req.Segment, 5)
			_, err := decodeSegmentCursor(req)
			require.NoError(t, err)
			tc.change(&req)
			cursor, err := decodeSegmentCursor(req)
			require.ErrorAs(t, err, new(*serviceerror.InvalidArgument))
			require.Nil(t, cursor)
		})
	}
}

func TestSegmentCursorEncodesSegmentAndMessageID(t *testing.T) {
	t.Parallel()
	req := testCursorRequest()
	req.NextPageToken = encodeSegmentCursor(req.Segment, 0)
	var envelope map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(req.NextPageToken, &envelope))
	require.Len(t, envelope, 2)
	require.Contains(t, envelope, "Segment")
	require.JSONEq(t, "0", string(envelope["MessageID"]))

	cursor, err := decodeSegmentCursor(req)
	require.NoError(t, err)
	require.Equal(t, &segmentCursor{Segment: req.Segment, MessageID: 0}, cursor)
}
