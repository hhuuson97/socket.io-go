package adapter

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	mapset "github.com/deckarep/golang-set/v2"
	"github.com/vmihailenco/msgpack/v5"
)

// This file implements the formats of @socket.io/redis-streams-adapter (and of the ClusterAdapter of socket.io-adapter),
// so that socket.io-go servers and Node.js servers can share a stream.
//
// A stream entry has 4 fields:
//
//	uid:  ID of the adapter that published the message (one per namespace and server)
//	nsp:  name of the namespace
//	type: message type (see clusterMessageType), as a decimal string
//	data: the message data: JSON (always an object, so it starts with "{"),
//	      or base64-encoded MessagePack if it contains binary data
//
// The data of a BROADCAST message is:
//
//	{"packet": {"type": 2, "data": ["event", ...args], "nsp": "/"}, "opts": {"rooms": [], "except": [], "flags": {}}}
//
// Binary values are []byte. Numbers decoded from JSON are json.Number.

type clusterMessageType int

const (
	clusterMessageInitialHeartbeat       clusterMessageType = 1
	clusterMessageHeartbeat              clusterMessageType = 2
	clusterMessageBroadcast              clusterMessageType = 3
	clusterMessageSocketsJoin            clusterMessageType = 4
	clusterMessageSocketsLeave           clusterMessageType = 5
	clusterMessageDisconnectSockets      clusterMessageType = 6
	clusterMessageFetchSockets           clusterMessageType = 7
	clusterMessageFetchSocketsResponse   clusterMessageType = 8
	clusterMessageServerSideEmit         clusterMessageType = 9
	clusterMessageServerSideEmitResponse clusterMessageType = 10
	clusterMessageBroadcastClientCount   clusterMessageType = 11
	clusterMessageBroadcastAck           clusterMessageType = 12
	clusterMessageAdapterClose           clusterMessageType = 13
)

// Socket.IO packet types, as used in the "packet" of a BROADCAST message.
const (
	socketIOPacketEvent       = 2
	socketIOPacketBinaryEvent = 5
)

// Encodes the data of a message as the "data" field of a stream entry.
func encodeMessageData(data map[string]any) (string, error) {
	if hasBinaryValue(data) {
		b, err := msgpack.Marshal(prepareForMsgpack(data))
		if err != nil {
			return "", err
		}
		return base64.StdEncoding.EncodeToString(b), nil
	}
	b, err := marshalJSON(data)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// Decodes the "data" field of a stream entry.
func decodeMessageData(raw string) (map[string]any, error) {
	var (
		value any
		err   error
	)
	if strings.HasPrefix(raw, "{") {
		value, err = unmarshalJSON([]byte(raw))
	} else {
		var b []byte
		b, err = base64.StdEncoding.DecodeString(raw)
		if err != nil {
			return nil, err
		}
		value, err = unmarshalMsgpack(b)
	}
	if err != nil {
		return nil, err
	}
	data, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("the message data is a %T, not an object", value)
	}
	return data, nil
}

func marshalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	e := json.NewEncoder(&buf)
	e.SetEscapeHTML(false)
	if err := e.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func unmarshalJSON(data []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber() // Keeps integers exact.
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

func unmarshalMsgpack(data []byte) (any, error) {
	d := msgpack.NewDecoder(bytes.NewReader(data))
	d.SetMapDecoder(func(d *msgpack.Decoder) (any, error) {
		return d.DecodeUntypedMap()
	})
	v, err := d.DecodeInterface()
	if err != nil {
		return nil, err
	}
	return normalizeMsgpackValue(v), nil
}

// Converts map[any]any (maps with non-string keys) to map[string]any, so that values can be encoded as JSON.
func normalizeMsgpackValue(v any) any {
	switch v := v.(type) {
	case map[any]any:
		m := make(map[string]any, len(v))
		for k, val := range v {
			m[fmt.Sprint(k)] = normalizeMsgpackValue(val)
		}
		return m
	case map[string]any:
		for k, val := range v {
			v[k] = normalizeMsgpackValue(val)
		}
		return v
	case []any:
		for i, val := range v {
			v[i] = normalizeMsgpackValue(val)
		}
		return v
	default:
		return v
	}
}

// Converts json.Number to integers or floats, which MessagePack encodes as numbers (instead of strings).
func prepareForMsgpack(v any) any {
	switch v := v.(type) {
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return i
		}
		if f, err := v.Float64(); err == nil {
			return f
		}
		return v.String()
	case map[string]any:
		m := make(map[string]any, len(v))
		for k, val := range v {
			m[k] = prepareForMsgpack(val)
		}
		return m
	case []any:
		s := make([]any, len(v))
		for i, val := range v {
			s[i] = prepareForMsgpack(val)
		}
		return s
	default:
		return v
	}
}

func hasBinaryValue(v any) bool {
	switch v := v.(type) {
	case []byte:
		return true
	case map[string]any:
		for _, val := range v {
			if hasBinaryValue(val) {
				return true
			}
		}
	case []any:
		for _, val := range v {
			if hasBinaryValue(val) {
				return true
			}
		}
	}
	return false
}

// Encodes the data of an event packet (["event", ...args]) in the Socket.IO wire format:
// the first buffer is the packet, the others are binary attachments.
func encodeEventPacket(nsp string, data []any) ([][]byte, error) {
	var attachments [][]byte
	replaced := replaceBinaryWithPlaceholders(data, &attachments)
	payload, err := marshalJSON(replaced)
	if err != nil {
		return nil, err
	}

	var b strings.Builder
	if len(attachments) > 0 {
		b.WriteString(strconv.Itoa(socketIOPacketBinaryEvent))
		b.WriteString(strconv.Itoa(len(attachments)))
		b.WriteByte('-')
	} else {
		b.WriteString(strconv.Itoa(socketIOPacketEvent))
	}
	if nsp != "/" {
		b.WriteString(nsp)
		b.WriteByte(',')
	}
	b.Write(payload)

	return append([][]byte{[]byte(b.String())}, attachments...), nil
}

func replaceBinaryWithPlaceholders(v any, attachments *[][]byte) any {
	switch v := v.(type) {
	case []byte:
		*attachments = append(*attachments, v)
		return map[string]any{"_placeholder": true, "num": len(*attachments) - 1}
	case map[string]any:
		m := make(map[string]any, len(v))
		for k, val := range v {
			m[k] = replaceBinaryWithPlaceholders(val, attachments)
		}
		return m
	case []any:
		s := make([]any, len(v))
		for i, val := range v {
			s[i] = replaceBinaryWithPlaceholders(val, attachments)
		}
		return s
	default:
		return v
	}
}

// Decodes an event packet encoded in the Socket.IO wire format, and returns its data (["event", ...args]).
func decodeEventPacket(buffers [][]byte) ([]any, error) {
	if len(buffers) == 0 || len(buffers[0]) == 0 {
		return nil, errors.New("empty packet")
	}
	s := buffers[0]
	i := 1 // Packet type.
	if s[0] == '0'+socketIOPacketBinaryEvent {
		dash := bytes.IndexByte(s, '-')
		if dash < 0 {
			return nil, errors.New("invalid binary packet: missing attachment count")
		}
		i = dash + 1
	}
	if i < len(s) && s[i] == '/' {
		comma := bytes.IndexByte(s[i:], ',')
		if comma < 0 {
			return nil, errors.New("invalid packet: missing namespace delimiter")
		}
		i += comma + 1
	}
	for i < len(s) && s[i] >= '0' && s[i] <= '9' { // Acknowledgement ID.
		i++
	}

	value, err := unmarshalJSON(s[i:])
	if err != nil {
		return nil, fmt.Errorf("invalid packet payload: %w", err)
	}
	data, ok := value.([]any)
	if !ok {
		return nil, errors.New("invalid packet payload: not an array")
	}
	restored, err := replacePlaceholdersWithBinary(data, buffers[1:])
	if err != nil {
		return nil, err
	}
	return restored.([]any), nil
}

func replacePlaceholdersWithBinary(v any, attachments [][]byte) (any, error) {
	switch v := v.(type) {
	case map[string]any:
		if placeholder, _ := v["_placeholder"].(bool); placeholder && len(v) == 2 {
			num, err := toInt(v["num"])
			if err != nil || num < 0 || num >= len(attachments) {
				return nil, fmt.Errorf("invalid binary placeholder: %v", v["num"])
			}
			return attachments[num], nil
		}
		for k, val := range v {
			r, err := replacePlaceholdersWithBinary(val, attachments)
			if err != nil {
				return nil, err
			}
			v[k] = r
		}
		return v, nil
	case []any:
		for i, val := range v {
			r, err := replacePlaceholdersWithBinary(val, attachments)
			if err != nil {
				return nil, err
			}
			v[i] = r
		}
		return v, nil
	default:
		return v, nil
	}
}

func toInt(v any) (int, error) {
	switch n := v.(type) {
	case json.Number:
		i, err := n.Int64()
		return int(i), err
	case int8:
		return int(n), nil
	case int16:
		return int(n), nil
	case int32:
		return int(n), nil
	case int64:
		return int(n), nil
	case int:
		return n, nil
	case uint8:
		return int(n), nil
	case uint16:
		return int(n), nil
	case uint32:
		return int(n), nil
	case uint64:
		if n > math.MaxInt32 {
			return 0, fmt.Errorf("number out of range: %d", n)
		}
		return int(n), nil
	case float32:
		return int(n), nil
	case float64:
		return int(n), nil
	default:
		return 0, fmt.Errorf("not a number: %T", v)
	}
}

func toStringSlice(v any) ([]string, error) {
	if v == nil {
		return nil, nil
	}
	values, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("not an array: %T", v)
	}
	s := make([]string, 0, len(values))
	for _, val := range values {
		str, ok := val.(string)
		if !ok {
			return nil, fmt.Errorf("not a string: %T", val)
		}
		s = append(s, str)
	}
	return s, nil
}

func roomsToStrings(rooms mapset.Set[Room]) []string {
	s := make([]string, 0)
	if rooms == nil {
		return s
	}
	rooms.Each(func(room Room) bool {
		s = append(s, string(room))
		return false
	})
	return s
}

func stringsToRooms(s []string) mapset.Set[Room] {
	rooms := mapset.NewSet[Room]()
	for _, room := range s {
		rooms.Add(Room(room))
	}
	return rooms
}

// Encodes broadcast options like encodeOptions in socket.io-adapter.
func encodeBroadcastOptions(opts *BroadcastOptions) map[string]any {
	flags := map[string]any{}
	if opts.Flags.Compress {
		flags["compress"] = true
	}
	if opts.Flags.Local {
		flags["local"] = true
	}
	return map[string]any{
		"rooms":  roomsToStrings(opts.Rooms),
		"except": roomsToStrings(opts.Except),
		"flags":  flags,
	}
}

type decodedBroadcastOptions struct {
	opts     *BroadcastOptions
	volatile bool
}

func decodeBroadcastOptions(v any) (decodedBroadcastOptions, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return decodedBroadcastOptions{}, fmt.Errorf("invalid opts: %T", v)
	}
	rooms, err := toStringSlice(m["rooms"])
	if err != nil {
		return decodedBroadcastOptions{}, fmt.Errorf("invalid opts.rooms: %w", err)
	}
	except, err := toStringSlice(m["except"])
	if err != nil {
		return decodedBroadcastOptions{}, fmt.Errorf("invalid opts.except: %w", err)
	}
	opts := NewBroadcastOptions()
	opts.Rooms = stringsToRooms(rooms)
	opts.Except = stringsToRooms(except)

	d := decodedBroadcastOptions{opts: opts}
	if flags, ok := m["flags"].(map[string]any); ok {
		opts.Flags.Compress, _ = flags["compress"].(bool)
		opts.Flags.Local, _ = flags["local"].(bool)
		d.volatile, _ = flags["volatile"].(bool)
	}
	return d, nil
}

// The "packet" of a BROADCAST message.
type broadcastPacket struct {
	// ["event", ...args]
	data   []any
	hasAck bool
}

func decodeBroadcastPacket(v any) (broadcastPacket, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return broadcastPacket{}, fmt.Errorf("invalid packet: %T", v)
	}
	packetType, err := toInt(m["type"])
	if err != nil {
		return broadcastPacket{}, fmt.Errorf("invalid packet.type: %w", err)
	}
	if packetType != socketIOPacketEvent && packetType != socketIOPacketBinaryEvent {
		return broadcastPacket{}, fmt.Errorf("unsupported packet type: %d", packetType)
	}
	data, ok := m["data"].([]any)
	if !ok || len(data) == 0 {
		return broadcastPacket{}, errors.New("invalid packet.data")
	}
	_, hasAck := m["id"]
	return broadcastPacket{data: data, hasAck: hasAck}, nil
}

// Encodes a session like socket.io does before persisting it: {sid, pid, rooms, data}, MessagePack and base64.
func encodeSession(session *SessionToPersist) (string, error) {
	rooms := make([]string, len(session.Rooms))
	for i, room := range session.Rooms {
		rooms[i] = string(room)
	}
	b, err := msgpack.Marshal(map[string]any{
		"sid":   string(session.SID),
		"pid":   string(session.PID),
		"rooms": rooms,
		// socket.data of Node.js servers. socket.io-go has no equivalent.
		"data": map[string]any{},
	})
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

func decodeSession(raw string) (*SessionToPersist, error) {
	b, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		return nil, err
	}
	value, err := unmarshalMsgpack(b)
	if err != nil {
		return nil, err
	}
	m, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("the session is a %T, not an object", value)
	}
	sid, _ := m["sid"].(string)
	pid, _ := m["pid"].(string)
	if sid == "" || pid == "" {
		return nil, errors.New("the session has no sid or pid")
	}
	rooms, err := toStringSlice(m["rooms"])
	if err != nil {
		return nil, fmt.Errorf("invalid session rooms: %w", err)
	}
	session := &SessionToPersist{SID: SocketID(sid), PID: PrivateSessionID(pid)}
	for _, room := range rooms {
		session.Rooms = append(session.Rooms, Room(room))
	}
	return session, nil
}
