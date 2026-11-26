package main

import (
	"bytes"
	"drpc-rust-conformance/generated"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"net/http/httptest"
	"os"
	"storj.io/drpc/drpchttp"
	"strings"
)

func httpTypedVectors() {
	for _, ct := range []string{"application/proto", "application/json", "application/grpc-web+proto", "application/grpc-web+json", "application/grpc-web-text+proto", "application/grpc-web-text+json"} {
		for _, data := range [][]byte{nil, {0, 1, 255}, []byte("<hello> é")} {
			message := &generated.Payload{Body: data}
			input, err := proto.Marshal(message)
			if strings.HasSuffix(ct, "json") {
				input, err = protojson.Marshal(message)
			}
			if err != nil {
				panic(err)
			}
			if strings.Contains(ct, "grpc-web") {
				header := make([]byte, 5)
				binary.BigEndian.PutUint32(header[1:], uint32(len(input)))
				input = append(header, input...)
			}
			if strings.Contains(ct, "-text") {
				input = []byte(base64.StdEncoding.EncodeToString(input))
			}
			for _, method := range []string{"Unary", "ServerStream"} {
				path := "/matrix.Echo/" + method
				request := httptest.NewRequest("POST", path, bytes.NewReader(input))
				request.Header.Set("Content-Type", ct)
				response := httptest.NewRecorder()
				drpchttp.New(typedHandler()).ServeHTTP(response, request)
				result := struct {
					ContentType string `json:"content_type"`
					Path        string `json:"path"`
					Input       string `json:"input"`
					Status      int    `json:"status"`
					OutputType  string `json:"output_type"`
					Body        string `json:"body"`
				}{ct, path, hex.EncodeToString(input), response.Code, response.Header().Get("Content-Type"), hex.EncodeToString(response.Body.Bytes())}
				if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
					panic(err)
				}
			}
		}
	}
}
