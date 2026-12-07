//go:build interop

package interop

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sio "github.com/hhuuson97/socket.io-go"
	eio "github.com/hhuuson97/socket.io-go/engine.io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	waitTimeout = 3 * time.Second
	// How long to wait before concluding that an event was not received.
	silence = 500 * time.Millisecond
)

// Tests the Go client against a server built with the official socket.io package (js/server.mjs).
func TestGoClientWithJSServer(t *testing.T) {
	// Unlike the JS client, the Go client doesn't add the default path by itself.
	url := startJSServer(t) + "/socket.io/"

	t.Run("acknowledges an event with JSON data", func(t *testing.T) {
		socket := connect(t, url, "/", nil)
		data := map[string]any{"text": "xin chào", "number": 42.0, "list": []any{1.0, "two", nil}}

		reply := make(chan map[string]any, 1)
		socket.Timeout(waitTimeout).Emit("echo", data, func(err error, r map[string]any) {
			assert.NoError(t, err)
			reply <- r
		})
		assert.Equal(t, data, receive(t, reply))
	})

	t.Run("acknowledges an event with binary data", func(t *testing.T) {
		socket := connect(t, url, "/", nil)
		data := sio.Binary{0, 1, 2, 127, 128, 255}

		reply := make(chan sio.Binary, 1)
		socket.Timeout(waitTimeout).Emit("echo-binary", data, func(err error, r sio.Binary) {
			assert.NoError(t, err)
			reply <- r
		})
		assert.Equal(t, data, receive(t, reply))
	})

	for _, transport := range []string{"polling", "websocket"} {
		t.Run("works with the "+transport+" transport only", func(t *testing.T) {
			socket := connect(t, url, "/", &sio.ManagerConfig{EIO: eio.ClientConfig{Transports: []string{transport}}})
			reply := make(chan string, 1)
			socket.Timeout(waitTimeout).Emit("echo", transport, func(err error, r string) {
				assert.NoError(t, err)
				reply <- r
			})
			assert.Equal(t, transport, receive(t, reply))
		})
	}

	t.Run("acknowledges an event emitted by the server", func(t *testing.T) {
		socket := connect(t, url, "/", nil)
		socket.OnEvent("question", func(n int, ack func(int)) {
			ack(n * 2)
		})

		answer := make(chan int, 1)
		socket.Timeout(waitTimeout).Emit("ask", 21, func(err error, a int) {
			assert.NoError(t, err)
			answer <- a
		})
		assert.Equal(t, 42, receive(t, answer))
	})

	t.Run("receives broadcasts with object data", func(t *testing.T) {
		receiver := connect(t, url, "/", nil)
		sender := connect(t, url, "/", nil)
		received := make(chan map[string]any, 1)
		receiver.OnEvent("object-news", func(data map[string]any) {
			received <- data
		})

		broadcast(t, sender, "", "object-news", map[string]any{"text": "hello"})
		assert.Equal(t, map[string]any{"text": "hello"}, receive(t, received))
	})

	t.Run("receives broadcasts with string data", func(t *testing.T) {
		receiver := connect(t, url, "/", nil)
		sender := connect(t, url, "/", nil)
		received := make(chan string, 1)
		receiver.OnEvent("news", func(data string) {
			received <- data
		})

		broadcast(t, sender, "", "news", "hello")
		assert.Equal(t, "hello", receive(t, received))
	})

	t.Run("room broadcasts only reach members", func(t *testing.T) {
		member := connect(t, url, "/", nil)
		outsider := connect(t, url, "/", nil)
		joined := make(chan struct{}, 1)
		member.Timeout(waitTimeout).Emit("join", "room1", func(err error) {
			assert.NoError(t, err)
			joined <- struct{}{}
		})
		receive(t, joined)

		memberReceived := make(chan map[string]any, 1)
		outsiderReceived := make(chan map[string]any, 1)
		member.OnEvent("room-news", func(data map[string]any) { memberReceived <- data })
		outsider.OnEvent("room-news", func(data map[string]any) { outsiderReceived <- data })

		broadcast(t, outsider, "room1", "room-news", map[string]any{"room": "room1"})
		assert.Equal(t, map[string]any{"room": "room1"}, receive(t, memberReceived))
		expectNothing(t, outsiderReceived)
	})

	t.Run("namespaces are isolated", func(t *testing.T) {
		admin := connect(t, url, "/admin", nil)
		root := connect(t, url, "/", nil)
		adminReceived := make(chan map[string]any, 1)
		rootReceived := make(chan map[string]any, 1)
		admin.OnEvent("admin-news", func(data map[string]any) { adminReceived <- data })
		root.OnEvent("admin-news", func(data map[string]any) { rootReceived <- data })

		broadcast(t, admin, "", "admin-news", map[string]any{"secret": true})
		assert.Equal(t, map[string]any{"secret": true}, receive(t, adminReceived))
		expectNothing(t, rootReceived)
	})

	t.Run("recovers the session after the connection is closed", func(t *testing.T) {
		delay := 500 * time.Millisecond
		socket := connect(t, url, "/", &sio.ManagerConfig{ReconnectionDelay: &delay, ReconnectionDelayMax: &delay})
		sender := connect(t, url, "/", nil)

		messages := make(chan map[string]any, 10)
		socket.OnEvent("msg", func(data map[string]any) { messages <- data })
		recovered := make(chan bool, 1)
		socket.OnEvent("welcome", func(data map[string]any) {
			recovered <- data["recovered"] == true
		})

		broadcast(t, sender, "", "msg", map[string]any{"n": 1.0})
		assert.Equal(t, map[string]any{"n": 1.0}, receive(t, messages))

		disconnected := make(chan sio.Reason, 1)
		socket.OnceDisconnect(func(reason sio.Reason) { disconnected <- reason })
		socket.Emit("drop-me")
		receive(t, disconnected)

		// Sent while the client is disconnected.
		broadcast(t, sender, "", "msg", map[string]any{"n": 2.0})
		broadcast(t, sender, "", "msg", map[string]any{"n": 3.0})

		assert.True(t, receive(t, recovered), "the server should have restored the session")
		assert.True(t, socket.Recovered(), "the client should know that its session was restored")
		assert.Equal(t, map[string]any{"n": 2.0}, receive(t, messages))
		assert.Equal(t, map[string]any{"n": 3.0}, receive(t, messages))
		expectNothing(t, messages)
	})
}

// Starts js/server.mjs with the given environment variables ("KEY=value") and returns its base URL.
func startJSServer(t *testing.T, env ...string) string {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	jsDir, err := filepath.Abs("js")
	require.NoError(t, err)

	cmd := exec.Command("node", "server.mjs")
	cmd.Dir = jsDir
	cmd.Env = append(os.Environ(), env...)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = &testLogWriter{t: t}
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		stdin.Close() // The server exits when its stdin is closed.
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			cmd.Process.Kill()
		}
	})

	port := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if p, ok := strings.CutPrefix(line, "LISTENING "); ok {
				port <- p
			} else {
				t.Logf("server.mjs: %s", line)
			}
		}
	}()
	select {
	case p := <-port:
		return "http://127.0.0.1:" + p
	case <-time.After(10 * time.Second):
		t.Fatalf("server.mjs didn't start; run `npm ci` in %s", jsDir)
		return ""
	}
}

type testLogWriter struct{ t *testing.T }

func (w *testLogWriter) Write(p []byte) (int, error) {
	w.t.Logf("server.mjs (stderr): %s", p)
	return len(p), nil
}

// Connects a socket with its own manager (connection).
func connect(t *testing.T, url, namespace string, config *sio.ManagerConfig) sio.ClientSocket {
	t.Helper()
	// Set INTEROP_DEBUG=1 to print the Go client's debug logs (and DEBUG='engine*,socket.io*' for the server's).
	if os.Getenv("INTEROP_DEBUG") != "" {
		if config == nil {
			config = &sio.ManagerConfig{}
		}
		config.Debugger = sio.NewPrintDebugger()
		config.EIO.Debugger = sio.NewPrintDebugger()
	}
	manager := sio.NewManager(url, config)
	manager.OnError(func(err error) { t.Logf("manager error: %v", err) })
	socket := manager.Socket(namespace, nil)
	connected := make(chan struct{}, 1)
	socket.OnceConnect(func() { connected <- struct{}{} })
	socket.OnConnectError(func(err any) { t.Logf("connect error: %v", err) })
	socket.Connect()
	t.Cleanup(socket.Disconnect)
	receive(t, connected)
	return socket
}

// Asks the server to broadcast event(data) to the namespace (or to a room) and waits until it's done.
func broadcast(t *testing.T, sender sio.ClientSocket, room, event string, data any) {
	t.Helper()
	done := make(chan struct{}, 1)
	sender.Timeout(waitTimeout).Emit("broadcast", room, event, data, func(err error) {
		assert.NoError(t, err)
		done <- struct{}{}
	})
	receive(t, done)
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitTimeout):
		t.Fatal("timed out")
		var zero T
		return zero
	}
}

func expectNothing[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("unexpected: %v", v)
	case <-time.After(silence):
	}
}
