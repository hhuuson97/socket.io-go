//go:build interop

// Interoperability tests against the official JavaScript client (socket.io-client).
//
// The Go side starts three Socket.IO servers that share a Redis instance through the Redis stream adapter:
//   - A and B: connection state recovery enabled, same stream (two nodes of one cluster)
//   - C: connection state recovery disabled, its own stream
//
// The JS side (js/interop.test.mjs) connects to them with socket.io-client and runs the test cases.
//
// See also js_server_test.go (the Go client against a Node.js server) and cluster_test.go
// (a socket.io-go server and a Node.js server in the same cluster).
//
// Run:
//
//	cd interop/js && npm ci && cd ../..
//	go test -tags interop -count=1 ./interop/
//
// By default an in-process miniredis is used. Set REDIS_ADDR (e.g. localhost:6379) to use a real Redis.
package interop

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	sio "github.com/hhuuson97/socket.io-go"
	"github.com/hhuuson97/socket.io-go/adapter"
	"github.com/redis/go-redis/v9"
)

const jsTestTimeout = 2 * time.Minute

func TestInteropWithJSClient(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	jsDir, err := filepath.Abs("js")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(jsDir, "node_modules", "socket.io-client")); err != nil {
		t.Fatalf("socket.io-client is not installed: run `npm ci` in %s", jsDir)
	}

	redisClient, _ := newRedisClient(t)
	// Unique stream names, so that runs against a shared Redis don't see each other's entries.
	runID := fmt.Sprintf("%d", time.Now().UnixNano())
	clusterStream := "sio-interop-" + runID
	standaloneStream := "sio-interop-norecovery-" + runID

	serverA := startServer(t, redisClient, clusterStream, true)
	serverB := startServer(t, redisClient, clusterStream, true)
	serverC := startServer(t, redisClient, standaloneStream, false)

	ctx, cancel := context.WithTimeout(context.Background(), jsTestTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "--test", "--test-reporter=spec", "interop.test.mjs")
	cmd.Dir = jsDir
	cmd.Env = append(os.Environ(),
		"SERVER_A_URL="+serverA,
		"SERVER_B_URL="+serverB,
		"SERVER_NO_RECOVERY_URL="+serverC,
	)
	output, err := cmd.CombinedOutput()
	t.Logf("node output:\n%s", output)
	if err != nil {
		t.Fatalf("JS interop tests failed: %v", err)
	}
}

// Returns a client and the address of the Redis server.
func newRedisClient(t *testing.T) (*redis.Client, string) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = miniredis.RunT(t).Addr()
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { client.Close() })

	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("connecting to Redis at %s: %v", addr, err)
	}
	return client, addr
}

// Starts a server and returns its URL.
func startServer(t *testing.T, redisClient *redis.Client, streamName string, recovery bool) string {
	config := &sio.ServerConfig{
		AdapterCreator: adapter.NewRedisStreamAdapterCreator(redisClient, &adapter.RedisStreamAdapterOptions{
			StreamName:               streamName,
			ConnectionStateRecovery:  recovery,
			MaxDisconnectionDuration: time.Minute,
			BlockDuration:            100 * time.Millisecond,
			ErrorHandler:             func(err error) { t.Logf("redis stream adapter (%s): %v", streamName, err) },
		}),
	}
	config.ServerConnectionStateRecovery.Enabled = recovery
	config.ServerConnectionStateRecovery.MaxDisconnectionDuration = time.Minute

	io := sio.NewServer(config)
	setupNamespace(io.Of("/"))
	setupNamespace(io.Of("/admin"))
	if err := io.Run(); err != nil {
		t.Fatal(err)
	}

	ts := httptest.NewServer(io)
	t.Cleanup(ts.Close)
	t.Cleanup(func() { io.Close() }) // Runs before ts.Close.
	return ts.URL
}

// The events the JS tests use.
func setupNamespace(nsp *sio.Namespace) {
	nsp.OnConnection(func(socket sio.ServerSocket) {
		// Lets the client know whether the server restored its session
		// (the client's own `recovered` flag is only set when it reconnects by itself).
		socket.Emit("welcome", socket.Recovered())

		socket.OnEvent("echo", func(data any, ack func(any)) {
			ack(data)
		})

		socket.OnEvent("echo-binary", func(data sio.Binary, ack func(sio.Binary)) {
			ack(data)
		})

		socket.OnEvent("join", func(room string, ack func()) {
			socket.Join(sio.Room(room))
			ack()
		})

		// Broadcasts event(data) to the whole namespace, or to a room if room is not empty.
		// The ack is sent after the packet was published to Redis.
		socket.OnEvent("broadcast", func(room string, event string, data string, ack func()) {
			if room == "" {
				nsp.Emit(event, data)
			} else {
				nsp.To(sio.Room(room)).Emit(event, data)
			}
			ack()
		})

		// Like broadcast, with binary data.
		socket.OnEvent("broadcast-binary", func(room string, event string, data sio.Binary, ack func()) {
			if room == "" {
				nsp.Emit(event, data)
			} else {
				nsp.To(sio.Room(room)).Emit(event, data)
			}
			ack()
		})

		// Makes every socket of the cluster join the room.
		socket.OnEvent("sockets-join", func(room string, ack func()) {
			nsp.SocketsJoin(sio.Room(room))
			ack()
		})

		// Disconnects every socket of the cluster in the room.
		socket.OnEvent("disconnect-room", func(room string, ack func()) {
			ack()
			nsp.In(sio.Room(room)).DisconnectSockets(false)
		})
	})
}
