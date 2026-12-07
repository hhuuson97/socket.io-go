package adapter

import (
	"context"
	"encoding/base64"
	"testing"

	"github.com/hhuuson97/socket.io-go/parser"
	jsonparser "github.com/hhuuson97/socket.io-go/parser/json"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

func TestMessageDataUsesJSONWithoutBinary(t *testing.T) {
	encoded, err := encodeMessageData(map[string]any{"packet": map[string]any{"data": []any{"ev", "<b>"}}})
	require.NoError(t, err)
	// Like JSON.stringify: HTML characters are not escaped.
	assert.Equal(t, `{"packet":{"data":["ev","<b>"]}}`, encoded)

	decoded, err := decodeMessageData(encoded)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"packet": map[string]any{"data": []any{"ev", "<b>"}}}, decoded)
}

func TestMessageDataUsesMsgpackWithBinary(t *testing.T) {
	data := map[string]any{"packet": map[string]any{"data": []any{"ev", []byte{0, 1, 255}, map[string]any{"n": int64(42)}}}}
	encoded, err := encodeMessageData(data)
	require.NoError(t, err)

	raw, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(t, err, "binary data must be base64-encoded MessagePack")
	var v map[string]any
	require.NoError(t, msgpack.Unmarshal(raw, &v))

	decoded, err := decodeMessageData(encoded)
	require.NoError(t, err)
	args := decoded["packet"].(map[string]any)["data"].([]any)
	assert.Equal(t, "ev", args[0])
	assert.Equal(t, []byte{0, 1, 255}, args[1])
	n, err := toInt(args[2].(map[string]any)["n"])
	require.NoError(t, err)
	assert.Equal(t, 42, n)
}

func TestEventPacketRoundTrip(t *testing.T) {
	data := []any{"ev", "text", []byte("bin"), map[string]any{"nested": []byte("more")}}
	buffers, err := encodeEventPacket("/admin", data)
	require.NoError(t, err)
	require.Len(t, buffers, 3)
	assert.Contains(t, string(buffers[0]), "52-/admin,")

	decoded, err := decodeEventPacket(buffers)
	require.NoError(t, err)
	assert.Equal(t, data, decoded)
}

func TestSessionRoundTrip(t *testing.T) {
	session := &SessionToPersist{SID: "sid", PID: "pid", Rooms: []Room{"sid", "room1"}}
	encoded, err := encodeSession(session)
	require.NoError(t, err)

	// The format of socket.io (Node.js): {sid, pid, rooms, data}.
	raw, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(t, err)
	var v map[string]any
	require.NoError(t, msgpack.Unmarshal(raw, &v))
	assert.Equal(t, "sid", v["sid"])
	assert.Equal(t, "pid", v["pid"])
	assert.Equal(t, []any{"sid", "room1"}, v["rooms"])
	assert.Contains(t, v, "data")

	decoded, err := decodeSession(encoded)
	require.NoError(t, err)
	assert.Equal(t, session, decoded)
}

// The entries must have the format of @socket.io/redis-streams-adapter.
func TestRedisStreamEntryFormat(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	n := newRedisStreamTestNode(t, client, "/admin", RedisStreamAdapterOptions{})

	opts := NewBroadcastOptions()
	opts.Rooms.Add("room1")
	opts.Except.Add("room2")
	n.adapter.Broadcast(eventHeader("/admin"), []any{"ev", "hello"}, opts)

	entries, err := client.XRange(context.Background(), DefaultStreamName, "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, entries, 1)
	values := entries[0].Values
	assert.Equal(t, n.adapter.uid, values["uid"])
	assert.Equal(t, "/admin", values["nsp"])
	assert.Equal(t, "3", values["type"])
	assert.JSONEq(t, `{
		"packet": {"type": 2, "data": ["ev", "hello"], "nsp": "/admin"},
		"opts": {"rooms": ["room1"], "except": ["room2"], "flags": {}}
	}`, values["data"].(string))
}

// An entry published by a Node.js server, with binary data.
func TestRedisStreamReceivesBinaryFromOtherServers(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	n := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{ConnectionStateRecovery: true})

	b, err := msgpack.Marshal(map[string]any{
		"packet": map[string]any{"type": 2, "data": []any{"ev", []byte{1, 2, 3}}, "nsp": "/"},
		"opts":   map[string]any{"rooms": []string{}, "except": []string{}, "flags": map[string]any{}},
	})
	require.NoError(t, err)
	id, err := client.XAdd(context.Background(), &redis.XAddArgs{
		Stream: DefaultStreamName,
		Values: []any{"uid", "node", "nsp", "/", "type", "3", "data", base64.StdEncoding.EncodeToString(b)},
	}).Result()
	require.NoError(t, err)

	r := n.expectPacket(t)
	require.Len(t, r.buffers, 2)
	assert.Equal(t, `51-["ev",{"_placeholder":true,"num":0},"`+id+`"]`, string(r.buffers[0]))
	assert.Equal(t, []byte{1, 2, 3}, r.buffers[1])
}

// Binary values are encoded twice: for the stream and for the local sockets.
func TestRedisStreamBroadcastsBinary(t *testing.T) {
	_, client := newRedisStreamTestEnv(t)
	a := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{ConnectionStateRecovery: true})
	b := newRedisStreamTestNode(t, client, "/", RedisStreamAdapterOptions{ConnectionStateRecovery: true})

	header := &parser.PacketHeader{Type: parser.PacketTypeEvent, Namespace: "/"}
	a.adapter.Broadcast(header, []any{"bin", jsonparser.Binary{1, 2, 3}}, NewBroadcastOptions())

	for _, n := range []*redisStreamTestNode{a, b} {
		r := n.expectPacket(t)
		require.Len(t, r.buffers, 2)
		assert.Regexp(t, `^51-["bin",{"_placeholder":true,"num":0},"[0-9]+-[0-9]+"]$`, string(r.buffers[0]))
		assert.Equal(t, []byte{1, 2, 3}, r.buffers[1])
	}
}
