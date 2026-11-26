package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"

	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcstream"
	"storj.io/drpc/drpcwire"
)

type flushStateWriter struct {
	entered, release chan struct{}
	fail             bool
}

func (w flushStateWriter) Write(data []byte) (int, error) {
	close(w.entered)
	<-w.release
	if w.fail {
		return 0, io.ErrClosedPipe
	}
	return len(data), nil
}

// RawWrite buffers the whole packet; RawFlush then owns the stream write lock
// while the underlying writer is blocked. No sleeps decide the event ordering.
func flushStateVectors() {
	for _, fail := range []bool{false, true} {
		for _, kind := range []drpcwire.Kind{drpcwire.KindClose, drpcwire.KindError, drpcwire.KindCancel} {
			writer := flushStateWriter{make(chan struct{}), make(chan struct{}), fail}
			stream := drpcstream.New(context.Background(), 1, drpcwire.NewWriter(writer, 4096))
			if err := stream.RawWrite(drpcwire.KindMessage, []byte("whole message")); err != nil {
				panic(err)
			}
			result := make(chan error, 1)
			go func() { result <- stream.RawFlush() }()
			<-writer.entered
			if err := stream.HandlePacket(drpcwire.Packet{ID: drpcwire.ID{Stream: 1, Message: 1}, Kind: kind, Data: drpcwire.MarshalError(drpcerr.WithCode(errors.New("stop"), 77))}); err != nil {
				panic(err)
			}
			before := stream.IsFinished()
			close(writer.release)
			err := <-result
			send := outcome(err)
			if errors.Is(err, io.ErrClosedPipe) {
				send = stateOutcome{Kind: "transport"}
			}
			vector := struct {
				Fail           bool         `json:"fail"`
				Kind           uint8        `json:"kind"`
				FinishedBefore bool         `json:"finished_before"`
				Send           stateOutcome `json:"send"`
				FinishedAfter  bool         `json:"finished_after"`
			}{fail, uint8(kind), before, send, stream.IsFinished()}
			if err := json.NewEncoder(os.Stdout).Encode(vector); err != nil {
				panic(err)
			}
		}
	}

}
