package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"net/http/httptest"
	"os"

	"storj.io/drpc"
	"storj.io/drpc/drpchttp"
)

// JSON passthrough isolates HTTP framing from the message encoding contract.
type httpFrameEncoding struct{ rawEncoding }

func (httpFrameEncoding) JSONMarshal(msg drpc.Message) ([]byte, error) {
	return rawEncoding{}.Marshal(msg)
}
func (httpFrameEncoding) JSONUnmarshal(buf []byte, msg drpc.Message) error {
	return rawEncoding{}.Unmarshal(buf, msg)
}

type httpFrameHandler struct {
	payload []byte
	count   int
}

func (h httpFrameHandler) HandleRPC(stream drpc.Stream, _ string) error {
	for i := 0; i < h.count; i++ {
		if err := stream.MsgSend(&h.payload, httpFrameEncoding{}); err != nil {
			return err
		}
	}
	return nil
}
func httpFramingVectors() {
	contentTypes := []string{"", "application/proto", "application/protobuf", "application/json", "application/json; charset=utf-8", "Application/Json", "application/grpc-web+proto", "application/grpc-web+json", "application/grpc-web-text+proto", "application/grpc-web-text+json"}
	for _, ct := range contentTypes {
		for _, size := range []int{0, 1, 2, 763, 1024} {
			count := 1
			if len(ct) > 17 && ct[:17] == "application/grpc-" {
				count = 2
			}
			payload := bytes.Repeat([]byte{'x'}, size)
			request := httptest.NewRequest("POST", "/frames", nil)
			request.Header.Set("Content-Type", ct)
			response := httptest.NewRecorder()
			drpchttp.New(httpFrameHandler{payload, count}).ServeHTTP(response, request)
			result := struct {
				InputType  string `json:"input_type"`
				OutputType string `json:"output_type"`
				Size       int    `json:"size"`
				Count      int    `json:"count"`
				Status     int    `json:"status"`
				Body       string `json:"body"`
			}{ct, response.Header().Get("Content-Type"), size, count, response.Code, hex.EncodeToString(response.Body.Bytes())}
			if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
				panic(err)
			}
		}
	}
}
