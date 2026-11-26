package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"time"

	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcmetadata"
	"storj.io/drpc/drpcserver"
	"storj.io/drpc/drpcstats"
)

func statsVector() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = drpcmetadata.Add(ctx, "k", "v")
	clientIO, serverIO := net.Pipe()
	server := drpcserver.NewWithOptions(echoHandler{}, drpcserver.Options{CollectStats: true})
	done := make(chan struct{})
	go func() { defer close(done); _ = server.ServeOne(ctx, serverIO) }()
	client := drpcconn.NewWithOptions(clientIO, drpcconn.Options{CollectStats: true})
	for _, size := range []int{0, 1, 7, 129} {
		input := make([]byte, size)
		var output []byte
		if err := client.Invoke(ctx, "/echo", rawEncoding{}, &input, &output); err != nil {
			panic(err)
		}
	}
	input, output := []byte{}, []byte{}
	if err := client.Invoke(ctx, "/error", rawEncoding{}, &input, &output); err == nil {
		panic("expected remote error")
	}
	_ = client.Close()
	<-done
	if err := json.NewEncoder(os.Stdout).Encode(map[string]map[string]drpcstats.Stats{"client": client.Stats(), "server": server.Stats()}); err != nil {
		panic(err)
	}
}
