package main

import (
	"context"
	"encoding/json"
	"os"

	"storj.io/drpc"
	"storj.io/drpc/drpcpool"
)

// Pool.Get, Invoke, NewStream and their return ordering are the pinned Go
// implementation. Underlying RPCs supply completion signals without wire I/O.
type logicalConn struct{ *cacheConn }

func (c *logicalConn) Invoke(context.Context, string, drpc.Encoding, drpc.Message, drpc.Message) error {
	return nil
}
func (c *logicalConn) NewStream(ctx context.Context, _ string, _ drpc.Encoding) (drpc.Stream, error) {
	ctx, cancel := context.WithCancel(ctx)
	return &logicalStream{ctx: ctx, cancel: cancel}, nil
}

type logicalStream struct {
	drpc.Stream
	ctx    context.Context
	cancel context.CancelFunc
}

func (s *logicalStream) Context() context.Context { return s.ctx }
func (s *logicalStream) Close() error             { s.cancel(); return nil }

type logicalStep struct {
	Op     string `json:"op"`
	Handle int    `json:"handle"`
	Slot   int    `json:"slot"`
	Dials  int    `json:"dials"`
	Error  bool   `json:"error"`
	Closed []bool `json:"closed"`
}
type logicalVector struct {
	Capacity    int           `json:"capacity"`
	KeyCapacity int           `json:"key_capacity"`
	Steps       []logicalStep `json:"steps"`
}

func poolClientVectors() {
	ctx := context.Background()
	enc := json.NewEncoder(os.Stdout)
	for _, capacity := range []int{-1, 0, 1, 2} {
		for _, keyCapacity := range []int{-1, 0, 1} {
			pool := drpcpool.New[int, *logicalConn](drpcpool.Options{Capacity: capacity, KeyCapacity: keyCapacity})
			dials := 0
			dial := func(context.Context, int) (*logicalConn, error) {
				dials++
				c := &cacheConn{closed: make(chan struct{}), ready: make(chan struct{})}
				c.release()
				return &logicalConn{c}, nil
			}
			handles := []drpcpool.Conn{pool.Get(ctx, 0, dial), pool.Get(ctx, 0, dial), pool.Get(ctx, 1, dial)}
			streams := make([]drpc.Stream, 3)
			steps := []logicalStep{
				{Op: "created"}, {Op: "unary", Handle: 0}, {Op: "unary", Handle: 1},
				{Op: "open", Handle: 0, Slot: 0}, {Op: "open", Handle: 1, Slot: 1},
				{Op: "close", Handle: 0}, {Op: "unary", Handle: 0}, {Op: "finish", Slot: 0},
				{Op: "unary", Handle: 1}, {Op: "clear"}, {Op: "finish", Slot: 1},
				{Op: "unary", Handle: 1}, {Op: "open", Handle: 2, Slot: 2}, {Op: "clear"},
				{Op: "unary", Handle: 1}, {Op: "finish", Slot: 2}, {Op: "unary", Handle: 2},
				{Op: "close", Handle: 2}, {Op: "unary", Handle: 2}, {Op: "clear"}, {Op: "unary", Handle: 1},
			}
			vector := logicalVector{Capacity: capacity, KeyCapacity: keyCapacity}
			for _, step := range steps {
				switch step.Op {
				case "unary":
					step.Error = handles[step.Handle].Invoke(ctx, "/echo", nil, nil, nil) != nil
				case "open":
					var err error
					streams[step.Slot], err = handles[step.Handle].NewStream(ctx, "/echo", nil)
					step.Error = err != nil
				case "close":
					_ = handles[step.Handle].Close()
				case "finish":
					stream := streams[step.Slot]
					_ = stream.Close()
					<-stream.Context().Done() // Pool return must precede this signal.
					streams[step.Slot] = nil
				case "clear":
					_ = pool.Close()
				}
				step.Dials = dials
				for _, handle := range handles {
					closed := false
					select {
					case <-handle.Closed():
						closed = true
					default:
					}
					step.Closed = append(step.Closed, closed)
				}
				vector.Steps = append(vector.Steps, step)
			}
			_ = pool.Close()
			if err := enc.Encode(vector); err != nil {
				panic(err)
			}
		}
	}
}
