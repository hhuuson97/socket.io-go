package sio

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const orderTestEvents = 200

func TestEventsAreHandledInOrder(t *testing.T) {
	t.Run("server to client", func(t *testing.T) {
		io, _, manager, close := newTestServerAndClient(t, nil, nil)
		t.Cleanup(close)
		io.OnConnection(func(socket ServerSocket) {
			socket.OnEvent("start", func() {
				for i := 0; i < orderTestEvents; i++ {
					socket.Emit("n", i)
				}
			})
		})

		received := make(chan int, orderTestEvents)
		socket := manager.Socket("/", nil)
		socket.OnEvent("n", func(n int) { received <- n })
		connectAndWait(t, socket)
		t.Cleanup(socket.Disconnect)
		socket.Emit("start")

		for i := 0; i < orderTestEvents; i++ {
			require.Equal(t, i, receiveWithin(t, received))
		}
	})

	t.Run("client to server", func(t *testing.T) {
		io, _, manager, close := newTestServerAndClient(t, nil, nil)
		t.Cleanup(close)
		received := make(chan int, orderTestEvents)
		io.OnConnection(func(socket ServerSocket) {
			socket.OnEvent("n", func(n int) { received <- n })
		})

		socket := manager.Socket("/", nil)
		connectAndWait(t, socket)
		t.Cleanup(socket.Disconnect)
		for i := 0; i < orderTestEvents; i++ {
			socket.Emit("n", i)
		}

		for i := 0; i < orderTestEvents; i++ {
			require.Equal(t, i, receiveWithin(t, received))
		}
	})

	t.Run("a handler can wait for an acknowledgement", func(t *testing.T) {
		io, _, manager, close := newTestServerAndClient(t, nil, nil)
		t.Cleanup(close)
		io.OnConnection(func(socket ServerSocket) {
			socket.OnEvent("ping", func(ack func(string)) { ack("pong") })
		})

		socket := manager.Socket("/", nil)
		connectAndWait(t, socket)
		t.Cleanup(socket.Disconnect)

		// The event handlers run one at a time. Acknowledgements are not queued behind them,
		// so a handler that waits for one doesn't block forever.
		replies := make(chan string, 1)
		socket.OnEvent("ask", func() {
			reply := make(chan string, 1)
			socket.Emit("ping", func(r string) { reply <- r })
			replies <- receiveWithin(t, reply)
		})
		for _, s := range io.Sockets() {
			s.Emit("ask")
		}
		assert.Equal(t, "pong", receiveWithin(t, replies))
	})
}
