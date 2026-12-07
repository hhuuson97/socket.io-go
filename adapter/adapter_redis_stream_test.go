package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/hhuuson97/socket.io-go/parser"
	jsonparser "github.com/hhuuson97/socket.io-go/parser/json"
	"github.com/hhuuson97/socket.io-go/parser/json/serializer/stdjson"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	redisStreamTestTimeout   = 3 * time.Second
	redisStreamTestNoPacket  = 300 * time.Millisecond
	redisStreamTestBlockTime = 50 * time.Millisecond
)

type redisStreamReceived struct {
	sid     SocketID
	buffers [][]byte
}

type redisStreamTestNode struct {
	adapter  *RedisStreamAdapter
	store    *TestSocketStore
	received chan redisStreamReceived
	errors   chan error
}

func newRedisStreamTestEnv(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { client.Close() })
	return mr, client
}

// Creates an adapter for the namespace nsp with a single connected socket "s1".
func newRedisStreamTestNode(t *testing.T, client redis.Cmdable, nsp string, opts RedisStreamAdapterOptions) *redisStreamTestNode {
	n := &redisStreamTestNode{
		store:    NewTestSocketStore(),
		received: make(chan redisStreamReceived, 100),
		errors:   make(chan error, 100),
	}
	n.store.SetNamespace(nsp)
	n.store.SetSendBuffers(func(sid SocketID, buffers [][]byte) bool {
		n.received <- redisStreamReceived{sid: sid, buffers: buffers}
		return true
	})

	if opts.BlockDuration == 0 {
		opts.BlockDuration = redisStreamTestBlockTime
	}
	opts.ErrorHandler = func(err error) {
		select {
		case n.errors <- err:
		default:
		}
	}

	parserCreator := jsonparser.NewCreator(0, stdjson.New())
	n.adapter = NewRedisStreamAdapterCreator(client, &opts)(n.store, parserCreator).(*RedisStreamAdapter)
	t.Cleanup(n.adapter.Close)

	n.store.Set(NewTestSocket("s1"))
	n.adapter.AddAll("s1", []Room{"s1"})
	return n
}

func (n *redisStreamTestNode) expectPacket(t *testing.T) redisStreamReceived {
	t.Helper()
	select {
	case r := <-n.received:
		return r
	case <-time.After(redisStreamTestTimeout):
		t.Fatalf("expected a packet in namespace %s, got none", n.store.Namespace())
		return redisStreamReceived{}
	}
}

func (n *redisStreamTestNode) expectNoPacket(t *testing.T) {
	t.Helper()
	select {
	case r := <-n.received:
		t.Fatalf("expected no packet in namespace %s, got %q", n.store.Namespace(), r.buffers[0])
	case <-time.After(redisStreamTestNoPacket):
	}
}

func eventHeader(nsp string) *parser.PacketHeader {
	return &parser.PacketHeader{Type: parser.PacketTypeEvent, Namespace: nsp}
}

func encodeForTest(t *testing.T, header *parser.PacketHeader, v []any) string {
	t.Helper()
	p := jsonparser.NewCreator(0, stdjson.New())()
	buffers, err := p.Encode(header, &v)
	require.NoError(t, err)
	require.Len(t, buffers, 1)
	return string(buffers[0])
}

// Returns the JSON array of an encoded event packet, e.g. `2/admin,["ev","a"]` -> ["ev", "a"].
func decodeEventArgs(t *testing.T, buffer []byte) []any {
	t.Helper()
	i := bytes.IndexByte(buffer, '[')
	require.GreaterOrEqual(t, i, 0, "not an event packet: %q", buffer)
	var args []any
	require.NoError(t, json.Unmarshal(buffer[i:], &args))
	return args
}

func TestRedisStreamBroadcastAcrossNodes(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	a := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})
	b := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})

	header := eventHeader("/")
	v := []any{"message", "hello"}
	a.adapter.Broadcast(header, v, NewBroadcastOptions())

	expected := encodeForTest(t, header, v)
	for _, n := range []*redisStreamTestNode{a, b} {
		r := n.expectPacket(t)
		assert.Equal(t, SocketID("s1"), r.sid)
		assert.Equal(t, expected, string(r.buffers[0]))
	}
}

func TestRedisStreamBroadcastToRoom(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	a := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})
	b := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})
	b.adapter.AddAll("s1", []Room{"room1"})

	opts := NewBroadcastOptions()
	opts.Rooms.Add("room1")
	a.adapter.Broadcast(eventHeader("/"), []any{"message"}, opts)

	b.expectPacket(t)
	a.expectNoPacket(t)
}

// Issue #1: packets must not leak into other namespaces.
func TestRedisStreamNamespaceIsolation(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	root := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})
	admin1 := newRedisStreamTestNode(t, client, "/admin", RedisStreamAdapterOptions{})
	admin2 := newRedisStreamTestNode(t, client, "/admin", RedisStreamAdapterOptions{})

	admin1.adapter.Broadcast(eventHeader("/admin"), []any{"secret"}, NewBroadcastOptions())
	admin1.expectPacket(t)
	admin2.expectPacket(t)
	root.expectNoPacket(t)

	root.adapter.Broadcast(eventHeader("/"), []any{"public"}, NewBroadcastOptions())
	root.expectPacket(t)
	admin1.expectNoPacket(t)
	admin2.expectNoPacket(t)
}

// Issue #3: without connection state recovery, the payload must be sent unmodified.
func TestRedisStreamOffsetOnlyWithRecovery(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	withoutRecovery := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{StreamName: "without"})
	withRecovery := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{StreamName: "with", ConnectionStateRecovery: true})

	withoutRecovery.adapter.Broadcast(eventHeader("/"), []any{"message", "hello"}, NewBroadcastOptions())
	r := withoutRecovery.expectPacket(t)
	assert.Equal(t, []any{"message", "hello"}, decodeEventArgs(t, r.buffers[0]))

	withRecovery.adapter.Broadcast(eventHeader("/"), []any{"message", "hello"}, NewBroadcastOptions())
	r = withRecovery.expectPacket(t)
	args := decodeEventArgs(t, r.buffers[0])
	require.Len(t, args, 3)
	assert.NotEmpty(t, args[2])

	// Packets with an acknowledgement never get an offset.
	id := uint64(1)
	header := eventHeader("/")
	header.ID = &id
	withRecovery.adapter.Broadcast(header, []any{"message", "hello"}, NewBroadcastOptions())
	r = withRecovery.expectPacket(t)
	assert.Len(t, decodeEventArgs(t, r.buffers[0]), 2)
}

func TestRedisStreamSessionsDisabledWithoutRecovery(t *testing.T) {
	mr, client := newRedisStreamTestEnv(t)
	n := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})

	n.adapter.PersistSession(&SessionToPersist{SID: "s1", PID: "p1", Rooms: []Room{"s1"}})
	assert.False(t, mr.Exists(DefaultSessionKeyPrefix+"p1"))

	_, ok := n.adapter.RestoreSession("p1", "whatever")
	assert.False(t, ok)
}

// Issue #4: the packet the client already received must not be sent again,
// and packets of other namespaces must not be restored.
func TestRedisStreamRestoreSession(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	opts := RedisStreamAdapterOptions{ConnectionStateRecovery: true}
	n := newRedisStreamTestNode(t, client, "/", opts)
	admin := newRedisStreamTestNode(t, client, "/admin", opts)

	n.adapter.Broadcast(eventHeader("/"), []any{"message", "1"}, NewBroadcastOptions())
	args := decodeEventArgs(t, n.expectPacket(t).buffers[0])
	require.Len(t, args, 3)
	lastOffset := args[2].(string)

	n.adapter.PersistSession(&SessionToPersist{SID: "s1", PID: "p1", Rooms: []Room{"s1"}})

	n.adapter.Broadcast(eventHeader("/"), []any{"message", "2"}, NewBroadcastOptions())
	admin.adapter.Broadcast(eventHeader("/admin"), []any{"message", "admin"}, NewBroadcastOptions())
	n.adapter.Broadcast(eventHeader("/"), []any{"message", "3"}, NewBroadcastOptions())

	session, ok := n.adapter.RestoreSession("p1", lastOffset)
	require.True(t, ok)
	assert.Equal(t, SocketID("s1"), session.SID)
	assert.Equal(t, PrivateSessionID("p1"), session.PID)
	require.Len(t, session.MissedPackets, 2)
	for i, want := range []string{"2", "3"} {
		packet := session.MissedPackets[i]
		require.Len(t, packet.EncodedData, 1)
		args := decodeEventArgs(t, packet.EncodedData[0])
		assert.Equal(t, want, args[1])
		assert.Equal(t, packet.ID, args[2])
	}

	// A session can only be restored once.
	_, ok = n.adapter.RestoreSession("p1", lastOffset)
	assert.False(t, ok)
}

func TestRedisStreamRestoreSessionFiltersRooms(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	n := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{ConnectionStateRecovery: true})

	n.adapter.Broadcast(eventHeader("/"), []any{"message", "1"}, NewBroadcastOptions())
	lastOffset := decodeEventArgs(t, n.expectPacket(t).buffers[0])[2].(string)
	n.adapter.PersistSession(&SessionToPersist{SID: "s1", PID: "p1", Rooms: []Room{"s1", "r1"}})

	toR1 := NewBroadcastOptions()
	toR1.Rooms.Add("r1")
	toR2 := NewBroadcastOptions()
	toR2.Rooms.Add("r2")
	n.adapter.Broadcast(eventHeader("/"), []any{"message", "r1"}, toR1)
	n.adapter.Broadcast(eventHeader("/"), []any{"message", "r2"}, toR2)

	session, ok := n.adapter.RestoreSession("p1", lastOffset)
	require.True(t, ok)
	require.Len(t, session.MissedPackets, 1)
	assert.Equal(t, "r1", decodeEventArgs(t, session.MissedPackets[0].EncodedData[0])[1])
}

func TestRedisStreamRestoreUnknownSessionOrOffset(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	n := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{ConnectionStateRecovery: true})

	_, ok := n.adapter.RestoreSession("unknown", "unknown")
	assert.False(t, ok)

	n.adapter.PersistSession(&SessionToPersist{SID: "s1", PID: "p1", Rooms: []Room{"s1"}})
	_, ok = n.adapter.RestoreSession("p1", "unknown")
	assert.False(t, ok)
}

func TestRedisStreamOffsetsAreUniqueAcrossAdapters(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	opts := RedisStreamAdapterOptions{ConnectionStateRecovery: true}
	a := newRedisStreamTestNode(t, client, "/", opts)
	b := newRedisStreamTestNode(t, client, "/", opts)

	a.adapter.Broadcast(eventHeader("/"), []any{"message"}, NewBroadcastOptions())
	b.adapter.Broadcast(eventHeader("/"), []any{"message"}, NewBroadcastOptions())

	offsets := map[any]bool{}
	for i := 0; i < 2; i++ {
		offsets[decodeEventArgs(t, a.expectPacket(t).buffers[0])[1]] = true
	}
	assert.Len(t, offsets, 2)
}

// Issue #2: a malformed entry must be skipped, not terminate the process.
func TestRedisStreamSkipsMalformedEntries(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	n := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})

	err := client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: DefaultStreamName,
		Values: map[string]any{"foo": "bar"},
	}).Err()
	require.NoError(t, err)
	err = client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: DefaultStreamName,
		Values: map[string]any{"uid": "other", "nsp": "/", "type": "3", "data": "{not json"},
	}).Err()
	require.NoError(t, err)

	n.adapter.Broadcast(eventHeader("/"), []any{"message"}, NewBroadcastOptions())
	n.expectPacket(t)

	select {
	case err := <-n.errors:
		assert.Contains(t, err.Error(), "skipping stream entry")
	case <-time.After(redisStreamTestTimeout):
		t.Fatal("expected the malformed entry to be reported")
	}
}

// Simulates network outages between the adapter and Redis.
// (miniredis.Restart can't be used: blocking XREADs hang after a restart.)
type flakyDialer struct {
	mu    sync.Mutex
	down  bool
	conns []net.Conn
}

func (d *flakyDialer) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.down {
		return nil, errors.New("simulated outage")
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err == nil {
		d.conns = append(d.conns, conn)
	}
	return conn, err
}

func (d *flakyDialer) setDown(down bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.down = down
	if down {
		for _, conn := range d.conns {
			conn.Close()
		}
		d.conns = nil
	}
}

// Issue #2: a Redis outage must be reported and recovered from.
func TestRedisStreamRecoversFromRedisOutage(t *testing.T) {
	mr := miniredis.RunT(t)
	dialer := &flakyDialer{}
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), Dialer: dialer.dial, MaxRetries: -1})
	t.Cleanup(func() { client.Close() })
	n := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})

	dialer.setDown(true)
	select {
	case <-n.errors:
	case <-time.After(redisStreamTestTimeout):
		t.Fatal("expected the outage to be reported")
	}

	// Broadcasting while Redis is down is reported, not fatal.
	n.adapter.Broadcast(eventHeader("/"), []any{"lost"}, NewBroadcastOptions())

	dialer.setDown(false)
	n.adapter.Broadcast(eventHeader("/"), []any{"message", "after"}, NewBroadcastOptions())

	deadline := time.After(2 * redisStreamMaxBackoff)
	for {
		select {
		case r := <-n.received:
			if args := decodeEventArgs(t, r.buffers[0]); len(args) == 2 && args[1] == "after" {
				return
			}
		case <-deadline:
			t.Fatal("expected the adapter to resume reading after Redis came back")
		}
	}
}

// Issue #5: Close must stop the reader, even while Redis is unreachable.
func TestRedisStreamClose(t *testing.T) {
	mr, client := newRedisStreamTestEnv(t)
	closed := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})
	open := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{})

	waitClose := func(a *RedisStreamAdapter) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			a.Close()
			a.Close() // Must be idempotent.
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(redisStreamTestTimeout):
			t.Fatal("Close didn't return")
		}
	}

	waitClose(closed.adapter)

	open.adapter.Broadcast(eventHeader("/"), []any{"message"}, NewBroadcastOptions())
	open.expectPacket(t)
	closed.expectNoPacket(t)

	mr.Close()
	waitClose(open.adapter)
}

func TestNextStreamID(t *testing.T) {
	tests := []struct {
		in, out string
		err     bool
	}{
		{in: "1700000000000-0", out: "1700000000000-1"},
		{in: "1700000000000-41", out: "1700000000000-42"},
		{in: "5-18446744073709551615", out: "6-0"},
		{in: "invalid", err: true},
		{in: "a-1", err: true},
		{in: "1-b", err: true},
	}
	for _, test := range tests {
		out, err := nextStreamID(test.in)
		if test.err {
			assert.Error(t, err, test.in)
			continue
		}
		require.NoError(t, err, test.in)
		assert.Equal(t, test.out, out)
	}
}
