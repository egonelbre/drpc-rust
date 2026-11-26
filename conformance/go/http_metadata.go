package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"

	"storj.io/drpc/drpchttp"
	"storj.io/drpc/drpcmetadata"
)

func httpMetadataVectors() {
	cases := [][]string{
		{}, {""}, {"a=b", "a=last"}, {"a", "=b", "c="},
		{"key+=value+tail", "a=b=c"}, {"%3d=%25%3D%25"},
		{"good=value", "bad=%"}, {"%0"}, {"%gg=x"}, {"a=%1x"},
		{"a%00=%FF"}, {"a\x00=\xff"}, {" leading = trailing "},
	}
	for i := 0; i < 256; i++ {
		cases = append(cases, []string{fmt.Sprintf("k%%%02X=v%%%02x", i, 255-i)})
	}
	for _, entries := range cases {
		req := &http.Request{Header: http.Header{"X-Drpc-Metadata": entries}}
		result := struct {
			Entries  []string          `json:"entries"`
			Panic    bool              `json:"panic"`
			Error    bool              `json:"error"`
			Metadata map[string]string `json:"metadata"`
		}{Entries: []string{}, Metadata: map[string]string{}}
		for _, entry := range entries {
			result.Entries = append(result.Entries, hex.EncodeToString([]byte(entry)))
		}
		func() {
			defer func() {
				if recover() != nil {
					result.Panic = true
				}
			}()
			ctx, err := drpchttp.Context(req)
			result.Error = err != nil
			if err == nil {
				metadata, _ := drpcmetadata.Get(ctx)
				for key, value := range metadata {
					result.Metadata[hex.EncodeToString([]byte(key))] = hex.EncodeToString([]byte(value))
				}
			}
		}()

		if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
			panic(err)
		}
	}
}
