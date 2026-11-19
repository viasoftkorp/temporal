package historydlq

import (
	"bytes"
	"encoding/json"
	"io"

	"go.temporal.io/api/serviceerror"
)

type segmentCursor struct {
	Segment   SegmentRef
	MessageID int64
}

func encodeSegmentCursor(segment SegmentRef, messageID int64) []byte {
	token, _ := json.Marshal(segmentCursor{Segment: segment, MessageID: messageID})
	return token
}

func decodeSegmentCursor(req ListEntriesRequest) (*segmentCursor, error) {
	if len(req.NextPageToken) == 0 {
		return nil, nil
	}
	var token struct {
		Segment   SegmentRef
		MessageID *int64
	}
	decoder := json.NewDecoder(bytes.NewReader(req.NextPageToken))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&token); err != nil {
		return nil, serviceerror.NewInvalidArgument("invalid history DLQ segment page token")
	}
	if decoder.Decode(new(any)) != io.EOF || token.Segment != req.Segment || token.MessageID == nil || *token.MessageID < 0 {
		return nil, serviceerror.NewInvalidArgument("history DLQ segment page token does not match the request")
	}
	return &segmentCursor{Segment: token.Segment, MessageID: *token.MessageID}, nil
}
