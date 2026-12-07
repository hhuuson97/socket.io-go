package sio

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const recoveryTestTimeout = 5 * time.Second

func newRecoveryTestServerAndClient(t *testing.T, useMiddlewares bool) (*Server, *Manager) {
	io, _, manager, close := newTestServerAndClient(
		t,
		&ServerConfig{
			ServerConnectionStateRecovery: ServerConnectionStateRecovery{
				Enabled:                  true,
				MaxDisconnectionDuration: time.Minute,
				UseMiddlewares:           useMiddlewares,
			},
		},
		// The tests reconnect by themselves, once the server has seen the disconnection
		// (and persisted the session): an automatic reconnection could be faster than that.
		&ManagerConfig{NoReconnection: true},
	)
	t.Cleanup(close)
	return io, manager
}

// The server broadcasts event(data) to everyone when a client emits "trigger".
func handleTrigger(io *Server) {
	io.OnConnection(func(socket ServerSocket) {
		socket.OnEvent("trigger", func(event string, data string, ack func()) {
			io.Emit(event, data)
			ack()
		})
	})
}

func trigger(t *testing.T, socket ClientSocket, event, data string) {
	t.Helper()
	done := make(chan struct{})
	socket.Timeout(recoveryTestTimeout).Emit("trigger", event, data, func(err error) {
		assert.NoError(t, err)
		close(done)
	})
	select {
	case <-done:
	case <-time.After(recoveryTestTimeout):
		t.Fatal("trigger timed out")
	}
}

func receiveWithin[T any](t *testing.T, ch <-chan T, what ...string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(recoveryTestTimeout):
		t.Fatal("timed out", what)
		var zero T
		return zero
	}
}

// Abruptly closes the connection of the socket, waits until both sides have seen it,
// calls whileDisconnected (if not nil) and reconnects.
func dropAndReconnect(t *testing.T, io *Server, socket ClientSocket, whileDisconnected func()) {
	t.Helper()
	serverDisconnected := make(chan struct{}, 1)
	for _, s := range io.Sockets() {
		if s.ID() == socket.ID() {
			s.OnDisconnect(func(reason Reason) { serverDisconnected <- struct{}{} })
		}
	}
	clientDisconnected := make(chan Reason, 1)
	socket.OnceDisconnect(func(reason Reason) { clientDisconnected <- reason })

	socket.Manager().eio.Close()
	receiveWithin(t, clientDisconnected, "client disconnection")
	receiveWithin(t, serverDisconnected, "server disconnection")

	if whileDisconnected != nil {
		whileDisconnected()
	}
	connectAndWait(t, socket)
}

func connectAndWait(t *testing.T, socket ClientSocket) {
	t.Helper()
	connected := make(chan struct{}, 1)
	socket.OnceConnect(func() { connected <- struct{}{} })
	socket.Connect()
	receiveWithin(t, connected, "connection")
}

func TestClientWithConnectionStateRecovery(t *testing.T) {
	t.Run("should call handlers whose last argument is a string, and record the offset", func(t *testing.T) {
		io, manager := newRecoveryTestServerAndClient(t, false)
		handleTrigger(io)
		socket := manager.Socket("/", nil)

		received := make(chan string, 1)
		socket.OnEvent("news", func(data string) { received <- data })
		connectAndWait(t, socket)
		t.Cleanup(socket.Disconnect)

		trigger(t, socket, "news", "hello")
		assert.Equal(t, "hello", receiveWithin(t, received))

		offset, ok := socket.(*clientSocket).lastOffset()
		require.True(t, ok)
		assert.NotEmpty(t, offset)
		assert.NotEqual(t, "hello", offset)
	})

	t.Run("should call handlers with several string arguments", func(t *testing.T) {
		io, manager := newRecoveryTestServerAndClient(t, false)
		io.OnConnection(func(socket ServerSocket) {
			socket.OnEvent("trigger", func(ack func()) {
				io.Emit("pair", "a", "b")
				ack()
			})
		})
		socket := manager.Socket("/", nil)

		received := make(chan [2]string, 1)
		socket.OnEvent("pair", func(a, b string) { received <- [2]string{a, b} })
		connectAndWait(t, socket)
		t.Cleanup(socket.Disconnect)

		done := make(chan struct{})
		socket.Emit("trigger", func() { close(done) })
		receiveWithin(t, done)
		assert.Equal(t, [2]string{"a", "b"}, receiveWithin(t, received))
	})

	t.Run("should call handlers that declare an acknowledgement function", func(t *testing.T) {
		io, manager := newRecoveryTestServerAndClient(t, false)
		handleTrigger(io)
		socket := manager.Socket("/", nil)

		received := make(chan string, 1)
		// The broadcast has no acknowledgement, but it has an offset where the function would be.
		socket.OnEvent("news", func(data string, ack func()) { received <- data })
		connectAndWait(t, socket)
		t.Cleanup(socket.Disconnect)

		trigger(t, socket, "news", "hello")
		assert.Equal(t, "hello", receiveWithin(t, received))
		offset, _ := socket.(*clientSocket).lastOffset()
		assert.NotEmpty(t, offset)
	})

	t.Run("should leave the arguments of events emitted to a single socket untouched", func(t *testing.T) {
		io, manager := newRecoveryTestServerAndClient(t, false)
		io.OnConnection(func(socket ServerSocket) {
			// Like the JS server, an offset is appended to events emitted to a single socket too.
			socket.OnEvent("trigger", func(ack func()) {
				socket.Emit("direct", "data")
				ack()
			})
		})
		socket := manager.Socket("/", nil)

		received := make(chan string, 1)
		socket.OnEvent("direct", func(data string) { received <- data })
		connectAndWait(t, socket)
		t.Cleanup(socket.Disconnect)

		done := make(chan struct{})
		socket.Emit("trigger", func() { close(done) })
		receiveWithin(t, done)
		assert.Equal(t, "data", receiveWithin(t, received))
		offset, _ := socket.(*clientSocket).lastOffset()
		assert.NotEmpty(t, offset)
		assert.NotEqual(t, "data", offset)
	})

	t.Run("should recover the session after the connection is closed", func(t *testing.T) {
		io, manager := newRecoveryTestServerAndClient(t, false)
		handleTrigger(io)

		serverRecovered := make(chan bool, 2)
		io.OnConnection(func(socket ServerSocket) {
			serverRecovered <- socket.Recovered()
		})

		socket := manager.Socket("/", nil)
		messages := make(chan string, 10)
		socket.OnEvent("msg", func(data string) { messages <- data })
		connectAndWait(t, socket)
		t.Cleanup(socket.Disconnect)
		assert.False(t, receiveWithin(t, serverRecovered))

		trigger(t, socket, "msg", "1")
		assert.Equal(t, "1", receiveWithin(t, messages))

		dropAndReconnect(t, io, socket, func() {
			io.Emit("msg", "2")
		})

		assert.True(t, receiveWithin(t, serverRecovered), "the server should restore the session")
		assert.True(t, socket.Recovered(), "the client should know that its session was restored")
		assert.Equal(t, "2", receiveWithin(t, messages))
		select {
		case m := <-messages:
			t.Fatalf("unexpected message: %s", m)
		case <-time.After(300 * time.Millisecond):
		}
	})

	t.Run("should merge the authentication data into the recovery fields", func(t *testing.T) {
		io, manager := newRecoveryTestServerAndClient(t, true)
		handleTrigger(io)

		auths := make(chan json.RawMessage, 2)
		io.Use(func(socket ServerSocket, handshake *Handshake) any {
			auths <- handshake.Auth
			return nil
		})

		socket := manager.Socket("/", &ClientSocketConfig{Auth: map[string]any{"token": "abc"}})
		connectAndWait(t, socket)
		t.Cleanup(socket.Disconnect)
		assert.JSONEq(t, `{"token":"abc"}`, string(receiveWithin(t, auths)))

		// Receive an event, so that the client has an offset to recover from.
		received := make(chan string, 1)
		socket.OnEvent("news", func(data string) { received <- data })
		trigger(t, socket, "news", "hello")
		receiveWithin(t, received)

		dropAndReconnect(t, io, socket, nil)

		var auth map[string]any
		require.NoError(t, json.Unmarshal(receiveWithin(t, auths), &auth))
		assert.Equal(t, "abc", auth["token"])
		assert.NotEmpty(t, auth["pid"])
		assert.Contains(t, auth, "offset")
		assert.True(t, socket.Recovered())
	})
}
