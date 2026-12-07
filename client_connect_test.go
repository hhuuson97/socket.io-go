package sio

import (
	"net"
	"testing"
	"time"

	eio "github.com/hhuuson97/socket.io-go/engine.io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Starts a TCP server that accepts connections but never answers, and returns its URL.
func startUnresponsiveServer(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			conns = append(conns, conn) // Keep it open.
		}
	}()
	t.Cleanup(func() {
		l.Close()
		<-done
		for _, conn := range conns {
			conn.Close()
		}
	})
	return "http://" + l.Addr().String() + "/socket.io/"
}

func TestManagerConnection(t *testing.T) {
	t.Run("should give up after the timeout", func(t *testing.T) {
		timeout := 300 * time.Millisecond
		manager := NewManager(startUnresponsiveServer(t), &ManagerConfig{
			NoReconnection: true,
			Timeout:        &timeout,
			EIO:            eio.ClientConfig{Transports: []string{"polling"}},
		})
		errs := make(chan error, 1)
		manager.OnError(func(err error) { errs <- err })
		socket := manager.Socket("/", nil)
		socket.Connect()
		t.Cleanup(socket.Disconnect)

		err := receiveWithin(t, errs)
		assert.ErrorContains(t, err, "timeout")
		assert.False(t, socket.Connected())
	})

	t.Run("should not block Disconnect while connecting", func(t *testing.T) {
		manager := NewManager(startUnresponsiveServer(t), &ManagerConfig{
			EIO: eio.ClientConfig{Transports: []string{"polling"}},
		})
		errs := make(chan error, 1)
		manager.OnError(func(err error) { errs <- err })
		reconnectAttempts := make(chan uint32, 1)
		manager.OnReconnectAttempt(func(attempt uint32) { reconnectAttempts <- attempt })
		socket := manager.Socket("/", nil)
		socket.Connect()
		time.Sleep(100 * time.Millisecond) // The connection attempt is in progress.

		done := make(chan struct{})
		go func() {
			socket.Disconnect()
			close(done)
		}()
		receiveWithin(t, done)

		// Closing aborts the connection attempt silently, and there is no reconnection.
		select {
		case err := <-errs:
			t.Fatalf("unexpected error: %v", err)
		case attempt := <-reconnectAttempts:
			t.Fatalf("unexpected reconnection attempt: %d", attempt)
		case <-time.After(1500 * time.Millisecond):
		}
	})

	t.Run("should connect again after Disconnect aborted a connection attempt", func(t *testing.T) {
		_, _, manager, close := newTestServerAndClient(t, &ServerConfig{AcceptAnyNamespace: true}, &ManagerConfig{NoReconnection: true})
		t.Cleanup(close)
		socket := manager.Socket("/", nil)
		socket.Connect()
		socket.Disconnect()
		connectAndWait(t, socket)
		assert.True(t, socket.Connected())
		socket.Disconnect()
	})

	t.Run("should not send packets emitted while connecting before the CONNECT packet", func(t *testing.T) {
		for i := 0; i < 20; i++ {
			io, _, manager, closeServer := newTestServerAndClient(t, nil, &ManagerConfig{NoReconnection: true})
			received := make(chan int, 100)
			io.OnConnection(func(socket ServerSocket) {
				socket.OnEvent("n", func(n int) { received <- n })
			})
			socket := manager.Socket("/", nil)
			disconnected := make(chan Reason, 1)
			socket.OnDisconnect(func(reason Reason) { disconnected <- reason })

			// Emit while the CONNECT packet is being sent.
			done := make(chan struct{})
			go func() {
				defer close(done)
				for n := 0; n < 50; n++ {
					socket.Emit("n", n)
					time.Sleep(50 * time.Microsecond)
				}
			}()
			socket.Connect()
			receiveWithin(t, done)

			for n := 0; n < 50; n++ {
				require.Equal(t, n, receiveWithin(t, received, "event"))
			}
			select {
			case reason := <-disconnected:
				t.Fatalf("disconnected: %s", reason)
			default:
			}
			socket.Disconnect()
			closeServer()
		}
	})
}
