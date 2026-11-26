package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"

	"storj.io/drpc"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcstream"
	"storj.io/drpc/drpcwire"
)

type stateOutcome struct {
	Kind string `json:"kind"`
	Code uint64 `json:"code"`
}

func outcome(err error) stateOutcome {
	switch {
	case err == nil:
		return stateOutcome{Kind: "ok"}
	case errors.Is(err, io.EOF), strings.HasSuffix(err.Error(), "send closed"):
		return stateOutcome{Kind: "eof"}
	case errors.Is(err, context.Canceled):
		return stateOutcome{Kind: "cancelled"}
	case err.Error() == "drpc: stream terminated by sending error":
		return stateOutcome{Kind: "error-sent"}
	case err.Error() == "drpc: stream terminated by sending close":
		return stateOutcome{Kind: "closed"}
	case drpc.ClosedError.Has(err):
		return stateOutcome{Kind: "closed"}
	case drpc.ProtocolError.Has(err), drpc.InternalError.Has(err):
		return stateOutcome{Kind: "protocol"}
	default:
		return stateOutcome{Kind: "remote", Code: drpcerr.Code(err)}
	}
}

type stateVector struct {
	Terminal      string       `json:"terminal,omitempty"`
	SendClosed    bool         `json:"send_closed"`
	RecvClosed    bool         `json:"recv_closed"`
	Kind          uint8        `json:"kind"`
	Control       bool         `json:"control"`
	Delivered     string       `json:"delivered"`
	Receive       stateOutcome `json:"receive"`
	Send          stateOutcome `json:"send"`
	Fatal         bool         `json:"fatal"`
	TerminalNoops bool         `json:"terminal_noops"`
}

// Exercise the exported Go state machine itself, not a duplicated transition table.
func stateVectors() { stateVectorsWithTerminals([]string{""}) }

func terminalStateVectors() {
	stateVectorsWithTerminals([]string{"local-close", "local-error", "local-cancel", "remote-close", "remote-error", "remote-cancel"})
}

func stateVectorsWithTerminals(terminals []string) {
	enc := json.NewEncoder(os.Stdout)
	for _, terminal := range terminals {
		for _, sendClosed := range []bool{false, true} {
			if terminal != "" && sendClosed {
				continue
			}
			for _, recvClosed := range []bool{false, true} {
				for _, kind := range []uint8{0, 1, 2, 3, 4, 5, 6, 7, 63} {
					for _, control := range []bool{false, true} {
						var output bytes.Buffer
						stream := drpcstream.New(context.Background(), 1, drpcwire.NewWriter(&output, 4096))
						vector := stateVector{Terminal: terminal, SendClosed: sendClosed, RecvClosed: recvClosed, Kind: kind, Control: control}
						if sendClosed {
							if err := stream.CloseSend(); err != nil {
								panic(err)
							}
						}
						if recvClosed {
							if err := stream.HandlePacket(drpcwire.Packet{ID: drpcwire.ID{Stream: 1, Message: 1}, Kind: drpcwire.KindCloseSend}); err != nil {
								panic(err)
							}
						}
						switch terminal {
						case "local-close":
							if err := stream.Close(); err != nil {
								panic(err)
							}
						case "local-error":
							if err := stream.SendError(drpcerr.WithCode(errors.New("initial error"), 77)); err != nil {
								panic(err)
							}
						case "local-cancel":
							stream.Cancel(context.Canceled)
						case "remote-close", "remote-error", "remote-cancel":
							kind := drpcwire.KindClose
							if terminal == "remote-error" {
								kind = drpcwire.KindError
							}
							if terminal == "remote-cancel" {
								kind = drpcwire.KindCancel
							}
							if err := stream.HandlePacket(drpcwire.Packet{ID: drpcwire.ID{Stream: 1, Message: 2}, Kind: kind, Data: drpcwire.MarshalError(drpcerr.WithCode(errors.New("initial error"), 77))}); err != nil {
								panic(err)
							}
						}
						data := []byte("event")
						if kind == uint8(drpcwire.KindError) {
							data = drpcwire.MarshalError(drpcerr.WithCode(errors.New("event error"), 91))
						}
						packet := drpcwire.Packet{ID: drpcwire.ID{Stream: 1, Message: 3}, Kind: drpcwire.Kind(kind), Control: control, Data: data}
						if packet.Kind == drpcwire.KindMessage && !recvClosed && !stream.IsTerminated() {
							handled := make(chan error, 1)
							go func() { handled <- stream.HandlePacket(packet) }()
							data, err := stream.RawRecv()
							if err != nil {
								panic(err)
							}
							vector.Delivered = hex.EncodeToString(data)
							vector.Fatal = <-handled != nil
						} else {
							vector.Fatal = stream.HandlePacket(packet) != nil
						}
						// This terminal sentinel also makes ignored-event processing
						// observable while preserving any earlier terminal/receive end.
						_ = stream.HandlePacket(drpcwire.Packet{ID: drpcwire.ID{Stream: 1, Message: 4}, Kind: drpcwire.KindError, Data: drpcwire.MarshalError(drpcerr.WithCode(errors.New("barrier"), 123))})
						_, receive := stream.RawRecv()
						vector.Receive = outcome(receive)
						vector.Send = outcome(stream.RawWrite(drpcwire.KindMessage, []byte("probe")))
						before := output.Len()
						closeErr := stream.Close()
						halfErr := stream.CloseSend()
						statusErr := stream.SendError(drpcerr.WithCode(errors.New("later"), 12))
						vector.TerminalNoops = closeErr == nil && halfErr == nil && statusErr == nil && output.Len() == before && stream.IsFinished()
						if err := enc.Encode(vector); err != nil {
							panic(err)
						}
					}
				}
			}
		}
	}

}
