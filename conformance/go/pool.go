package main

import (
	"encoding/json"
	"math/rand"
	"os"

	"storj.io/drpc"
	"storj.io/drpc/drpcpool"
)

// Only the readiness/close surface is faked: cache ordering and eviction run
// through the actual pinned Go pool, not a second implementation of its policy.
type cacheConn struct {
	drpc.Conn
	id     int
	closed chan struct{}
	ready  chan struct{}
}

func (c *cacheConn) Close() error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	return nil
}
func (c *cacheConn) Closed() <-chan struct{}    { return c.closed }
func (c *cacheConn) Unblocked() <-chan struct{} { return c.ready }
func (c *cacheConn) release() {
	select {
	case <-c.ready:
	default:
		close(c.ready)
	}
}

type cacheStep struct {
	Op     string `json:"op"`
	Key    int    `json:"key"`
	ID     int    `json:"id"`
	Busy   bool   `json:"busy"`
	Taken  int    `json:"taken"`
	Closed []int  `json:"closed"`
}
type cacheVector struct {
	Capacity    int         `json:"capacity"`
	KeyCapacity int         `json:"key_capacity"`
	Steps       []cacheStep `json:"steps"`
}

func poolVectors() {
	enc := json.NewEncoder(os.Stdout)
	for _, capacity := range []int{-1, 0, 1, 3} {
		for _, keyCapacity := range []int{-1, 0, 1, 2} {
			pool := drpcpool.New[int, *cacheConn](drpcpool.Options{Capacity: capacity, KeyCapacity: keyCapacity})
			vector := cacheVector{Capacity: capacity, KeyCapacity: keyCapacity}
			clients := []*cacheConn{nil}
			rng := rand.New(rand.NewSource(731))
			steps := []cacheStep{
				{Op: "put", Key: 0}, {Op: "put", Key: 1}, {Op: "put", Key: 1},
				{Op: "take", Key: 0}, {Op: "put", Key: 2, Busy: true},
				{Op: "take", Key: 2}, {Op: "put", Key: 2}, {Op: "take", Key: 2},
				{Op: "release", ID: 4}, {Op: "take", Key: 2}, {Op: "clear"},
				{Op: "put", Key: 0}, {Op: "take", Key: 0},
				// A lookup for another key must not remove closed entries
				// that still count toward the next global FIFO eviction.
				{Op: "clear"}, {Op: "put", Key: 0}, {Op: "put", Key: 1}, {Op: "put", Key: 2},
				{Op: "close", ID: 8}, {Op: "take", Key: 3}, {Op: "put", Key: 3},
			}
			for i := 0; i < 80; i++ {
				steps = append(steps, cacheStep{Op: []string{"put", "put", "take", "take", "release", "close", "clear"}[rng.Intn(7)], Key: rng.Intn(3), Busy: rng.Intn(4) == 0})
			}
			for _, step := range steps {
				switch step.Op {
				case "put":
					step.ID = len(clients)
					c := &cacheConn{id: step.ID, closed: make(chan struct{}), ready: make(chan struct{})}
					if !step.Busy {
						c.release()
					}
					clients = append(clients, c)
					pool.Put(step.Key, c)
				case "take":
					if c, ok := pool.Take(step.Key); ok {
						step.Taken = c.id
					}
				case "release", "close":
					if step.ID == 0 {
						step.ID = 1 + rng.Intn(len(clients)-1)
					}
					if step.Op == "release" {
						clients[step.ID].release()
					} else {
						_ = clients[step.ID].Close()
					}
				case "clear":
					_ = pool.Close()
				}
				step.Closed = []int{}
				for _, c := range clients[1:] {
					select {
					case <-c.closed:
						step.Closed = append(step.Closed, c.id)
					default:
					}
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
