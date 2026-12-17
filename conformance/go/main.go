// The executable oracle uses the pinned Go packages, never a second codec.
package main

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"os"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcmetadata"
	"storj.io/drpc/drpcmux"
	"storj.io/drpc/drpcwire"
)

type Packet struct {
	Stream  uint64 `json:"stream"`
	Message uint64 `json:"message"`
	Kind    uint8  `json:"kind"`
	Control bool   `json:"control"`
	Data    string `json:"data"`
}
type Request struct {
	Op     string `json:"op"`
	Wire   string `json:"wire"`
	Packet Packet `json:"packet"`
	Split  int    `json:"split"`
	Cap    int    `json:"cap"`
	Chunk  int    `json:"chunk"`
}
type Response struct {
	Wire     string            `json:"wire,omitempty"`
	Packets  []Packet          `json:"packets,omitempty"`
	Error    bool              `json:"error,omitempty"`
	Code     uint64            `json:"code,omitempty"`
	Message  string            `json:"message"`
	Metadata map[string]string `json:"metadata"`
}

func packet(p drpcwire.Packet) Packet {
	return Packet{p.ID.Stream, p.ID.Message, uint8(p.Kind), p.Control, hex.EncodeToString(p.Data)}
}

type chunkReader struct {
	r io.Reader
	n int
}

func (r chunkReader) Read(p []byte) (int, error) {
	if len(p) > r.n {
		p = p[:r.n]
	}
	return r.r.Read(p)
}
func execute(q Request) (r Response) {
	data, err := hex.DecodeString(q.Wire)
	if err != nil {
		r.Error = true
		return
	}
	switch q.Op {
	case "read":
		cap := q.Cap
		if cap == 0 {
			cap = 4096
		}
		var input io.Reader = bytes.NewReader(data)
		if q.Chunk > 0 {
			input = chunkReader{input, q.Chunk}
		}
		rd := drpcwire.NewReaderWithOptions(input, drpcwire.ReaderOptions{MaximumBufferSize: cap})
		for {
			p, e := rd.ReadPacket()
			if e == io.EOF {
				break
			}
			if e != nil {
				r.Error = true
				break
			}
			r.Packets = append(r.Packets, packet(p))
		}
	case "encode":
		d, e := hex.DecodeString(q.Packet.Data)
		if e != nil {
			r.Error = true
			break
		}
		p := drpcwire.Packet{ID: drpcwire.ID{Stream: q.Packet.Stream, Message: q.Packet.Message}, Kind: drpcwire.Kind(q.Packet.Kind), Control: q.Packet.Control, Data: d}
		var out []byte
		_ = drpcwire.SplitN(p, q.Split, func(f drpcwire.Frame) error { out = drpcwire.AppendFrame(out, f); return nil })
		r.Wire = hex.EncodeToString(out)
	case "metadata":
		m, e := drpcmetadata.Decode(data)
		r.Error = e != nil
		r.Metadata = map[string]string{}
		for k, v := range m {
			r.Metadata[hex.EncodeToString([]byte(k))] = hex.EncodeToString([]byte(v))
		}
	case "unknown-rpc":
		e := drpcmux.New().HandleRPC(nil, string(data))
		r.Code = drpcerr.Code(e)
		r.Message = hex.EncodeToString([]byte(e.Error()))
	case "status":
		e := drpcwire.UnmarshalError(data)
		r.Code = drpcerr.Code(e)
		r.Message = hex.EncodeToString([]byte(e.Error()))
	default:
		r.Error = true
	}
	return
}
func main() {
	if len(os.Args) > 1 && os.Args[1] == "printable-ranges" {
		printableRanges()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "states-flush" {
		flushStateVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "states-terminal" {
		terminalStateVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "http-typed" {
		httpTypedVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "http-stream" {
		httpStreamVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "http-service" {
		httpServiceVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "http-request" {
		httpRequestVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "http-status" {
		httpStatusVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "http-framing" {
		httpFramingVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "http-metadata" {
		httpMetadataVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "migrate" {
		migrationVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "stats" {
		statsVector()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "pool-clients" {
		poolClientVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "pool" {
		poolVectors()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "bench" {
		benchRPC()
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		serveRPC()
		return
	}
	if len(os.Args) > 2 && os.Args[1] == "client" {
		clientRPC(os.Args[2])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "states" {
		stateVectors()
		return
	}

	enc := json.NewEncoder(os.Stdout)
	if len(os.Args) > 1 && os.Args[1] == "vectors" {
		rng := rand.New(rand.NewSource(83741))
		ids := []uint64{1, 127, 128, 1<<63 - 1, 1 << 63, ^uint64(0)}
		for i := 0; i < 512; i++ {
			d := make([]byte, rng.Intn(256))
			_, _ = rng.Read(d)
			p := Packet{ids[i%len(ids)], ids[(i/len(ids))%len(ids)], uint8(i % 64), i%3 == 0, hex.EncodeToString(d)}
			q := Request{Op: "encode", Packet: p, Split: 1 + i%65}
			r := execute(q)
			if err := enc.Encode(struct {
				Packet Packet `json:"packet"`
				Wire   string `json:"wire"`
				Split  int    `json:"split"`
			}{p, r.Wire, q.Split}); err != nil {
				panic(err)
			}
		}
		return
	}
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 4096), 16<<20)
	for scanner.Scan() {
		var q Request
		if e := json.Unmarshal(scanner.Bytes(), &q); e != nil {
			fmt.Fprintln(os.Stderr, e)
			os.Exit(1)
		}
		if e := enc.Encode(execute(q)); e != nil {
			panic(e)
		}
	}
	if e := scanner.Err(); e != nil {
		panic(e)
	}
}
