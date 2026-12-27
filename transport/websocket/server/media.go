package server

import (
	"context"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/serializers"
	"github.com/rohitdas13595/llmpipe/transport/ws"
)

// MediaTransport is the telephony WebSocket transport alias.
type MediaTransport = ws.MediaTransport

// NewMediaTransport creates a serializer-driven telephony transport.
func NewMediaTransport(ser serializers.MediaSerializer, queue func(context.Context, []frames.Frame) error) *MediaTransport {
	return ws.NewMediaTransport(ser, queue)
}
