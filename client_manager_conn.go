package sio

import (
	"errors"
	"fmt"
	"math"
	"time"

	eio "github.com/hhuuson97/socket.io-go/engine.io"
	"github.com/hhuuson97/socket.io-go/engine.io/parser"
	"github.com/hhuuson97/socket.io-go/internal/sync"
)

// Manager methods that are directly related to
// connection, reconnection, and disconnection functionalities.

type clientConnectionState int

const (
	clientConnStateConnecting clientConnectionState = iota
	clientConnStateConnected
	clientConnStateReconnecting
	clientConnStateDisconnected
)

func (m *Manager) connected() bool {
	m.stateMu.RLock()
	defer m.stateMu.RUnlock()
	return m.state == clientConnStateConnected
}

// Returned by connect when Close is called while connecting.
var errConnectAborted = errors.New("sio: connection aborted by Close")

func (m *Manager) connect(recursed bool) (err error) {
	// recursed = Is this the first time we're running the connect method?
	// In other words: are we recursing?
	if !recursed {
		m.connectMu.Lock()
		defer m.connectMu.Unlock()

		m.skipReconnectMu.Lock()
		m.skipReconnect = false
		m.skipReconnectMu.Unlock()
	}

	m.stateMu.Lock()
	if m.state == clientConnStateConnected {
		m.stateMu.Unlock()
		return nil
	}
	m.state = clientConnStateConnecting
	m.stateMu.Unlock()

	// Close aborts the connection attempt by closing this channel.
	abort := make(chan struct{})
	m.dialAbortMu.Lock()
	m.dialAbort = abort
	m.dialAbortMu.Unlock()
	defer func() {
		m.dialAbortMu.Lock()
		if m.dialAbort == abort {
			m.dialAbort = nil
		}
		m.dialAbortMu.Unlock()
	}()

	var (
		active   = true
		activeMu sync.Mutex
	)
	callbacks := eio.Callbacks{
		OnPacket: func(packets ...*parser.Packet) {
			activeMu.Lock()
			if !active {
				activeMu.Unlock()
				return
			}
			activeMu.Unlock()
			m.onEIOPacket(packets...)
		},
		OnError: func(err error) {
			activeMu.Lock()
			if !active {
				activeMu.Unlock()
				return
			}
			activeMu.Unlock()
			m.onError(err)
		},
		OnClose: func(reason eio.Reason, err error) {
			activeMu.Lock()
			if !active {
				activeMu.Unlock()
				return
			}
			activeMu.Unlock()
			m.onClose(reason, err)
		},
	}

	// Dial without holding a lock: it can take a long time, and Close must not wait for it.
	_eio, err := m.dial(&callbacks, abort)
	if err != nil {
		activeMu.Lock()
		active = false // Ignore the callbacks of a connection that completes too late.
		activeMu.Unlock()
		m.resetParser()
		m.stateMu.Lock()
		m.state = clientConnStateDisconnected
		m.stateMu.Unlock()
		if err != errConnectAborted {
			m.errorHandlers.forEach(func(handler *ManagerErrorFunc) { (*handler)(err) }, true)
		}
		return err
	}

	m.eioMu.Lock()
	defer m.eioMu.Unlock()

	m.stateMu.Lock()
	m.state = clientConnStateConnected
	m.stateMu.Unlock()
	m.eio = _eio
	m.resetParser()
	m.closePacketQueue(m.eioPacketQueue)

	m.cleanup()
	m.subsMu.Lock()
	activeMu.Lock()
	if active {
		m.subs = append(m.subs, func() {
			activeMu.Lock()
			active = false
			activeMu.Unlock()
		})
	}
	activeMu.Unlock()
	m.subsMu.Unlock()

	m.eioPacketQueue = newPacketQueue()
	go m.eioPacketQueue.pollAndSend(_eio)
	m.openHandlers.forEach(func(handler *ManagerOpenFunc) { (*handler)() }, true)
	return
}

// Dials the Engine.IO connection. Gives up after m.timeout, or when abort is closed.
func (m *Manager) dial(callbacks *eio.Callbacks, abort chan struct{}) (eio.ClientSocket, error) {
	type result struct {
		socket eio.ClientSocket
		err    error
	}
	done := make(chan result, 1)
	go func() {
		socket, err := eio.Dial(m.url, callbacks, &m.eioConfig)
		done <- result{socket, err}
	}()

	// If we give up, close the connection in case it is established later.
	closeLater := func() {
		go func() {
			if r := <-done; r.socket != nil {
				r.socket.Close()
			}
		}()
	}

	timer := time.NewTimer(m.timeout)
	defer timer.Stop()
	select {
	case r := <-done:
		select {
		case <-abort: // Close was called at the same time.
			if r.socket != nil {
				r.socket.Close()
			}
			return nil, errConnectAborted
		default:
		}
		return r.socket, r.err
	case <-timer.C:
		closeLater()
		return nil, fmt.Errorf("sio: connection timeout (%s)", m.timeout)
	case <-abort:
		closeLater()
		return nil, errConnectAborted
	}
}

func (m *Manager) reconnect(recursed bool) {
	m.debug.Log("`reconnect` called")

	// recursed = Is this the first time we're running the reconnect method?
	// In other words: are we recursing?
	if !recursed {
		m.connectMu.Lock()
		defer m.connectMu.Unlock()

		m.skipReconnectMu.RLock()
		if m.skipReconnect {
			m.skipReconnectMu.RUnlock()
			m.debug.Log("Skipping reconnect")
			return
		}
		m.skipReconnectMu.RUnlock()
	}

	// If the state is 'connected', 'connecting', or 'reconnecting', etc; don't try to connect.
	//
	// If the state is 'reconnecting' or 'connecting', there is another goroutine trying to connect.
	// If the state is 'connected', there is nothing for this method to do.
	m.stateMu.Lock()
	if m.state != clientConnStateDisconnected {
		m.stateMu.Unlock()
		return
	}
	m.state = clientConnStateReconnecting
	m.stateMu.Unlock()

	attempts := m.backoff.attempts()
	didAttemptsReachedMaxAttempts := m.reconnectionAttempts > 0 && attempts >= m.reconnectionAttempts
	// Just in case
	didAttemptsReachedMaxInt := m.reconnectionAttempts == 0 && attempts == math.MaxUint32

	if didAttemptsReachedMaxAttempts || didAttemptsReachedMaxInt {
		m.debug.Log("Maximum attempts reached. Attempts made so far", attempts)
		m.backoff.reset()
		m.stateMu.Lock()
		m.state = clientConnStateDisconnected
		m.stateMu.Unlock()
		m.reconnectFailedHandlers.forEach(func(handler *ManagerReconnectFailedFunc) { (*handler)() }, true)
		return
	}

	delay := m.backoff.duration()
	m.debug.Log("Delay before reconnect attempt", delay)
	time.Sleep(delay)

	m.skipReconnectMu.RLock()
	if m.skipReconnect {
		m.skipReconnectMu.RUnlock()
		m.debug.Log("Skipping reconnect")
		return
	}
	m.skipReconnectMu.RUnlock()

	attempts = m.backoff.attempts()
	m.reconnectAttemptHandlers.forEach(func(handler *ManagerReconnectAttemptFunc) { (*handler)(attempts) }, true)

	m.skipReconnectMu.RLock()
	if m.skipReconnect {
		m.skipReconnectMu.RUnlock()
		m.debug.Log("Skipping reconnect")
		return
	}
	m.skipReconnectMu.RUnlock()

	m.debug.Log("Attempting to reconnect")
	err := m.connect(true)
	if err != nil {
		m.debug.Log("Reconnect failed", err)
		m.stateMu.Lock()
		m.state = clientConnStateDisconnected
		m.stateMu.Unlock()
		m.reconnectErrorHandlers.forEach(func(handler *ManagerReconnectErrorFunc) { (*handler)(err) }, true)
		m.reconnect(true)
		return
	}
	m.debug.Log("Reconnected")
	m.onReconnect()
}
