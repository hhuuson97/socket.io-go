package adapter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	mapset "github.com/deckarep/golang-set/v2"
	"github.com/hhuuson97/socket.io-go/parser"
	"github.com/redis/go-redis/v9"
)

// The Redis stream adapter is compatible with @socket.io/redis-streams-adapter (0.3.x):
// socket.io-go servers and Node.js servers can share a stream and form a single cluster.
//
// Supported across the cluster:
//   - broadcasts (Emit, To(room).Emit, Except(room).Emit, ...)
//   - SocketsJoin, SocketsLeave, DisconnectSockets
//   - connection state recovery: a session persisted by a server can be restored by any other server
//
// Only on the current server (Node.js servers use Redis pub/sub for these):
//   - broadcasts with an acknowledgement, FetchSockets, ServerSideEmit and ServerCount
//
// The defaults are the same as the ones of @socket.io/redis-streams-adapter.
// Node.js servers must use a single stream (streamCount: 1, the default).
const (
	DefaultStreamName       = "socket.io"
	DefaultMaxLen           = 10000
	DefaultReadCount        = 100
	DefaultSessionKeyPrefix = "sio:session:"
	DefaultBlockDuration    = 1 * time.Second

	redisStreamMinBackoff = 100 * time.Millisecond
	redisStreamMaxBackoff = 5 * time.Second

	// Like RESTORE_SESSION_MAX_XRANGE_CALLS in @socket.io/redis-streams-adapter.
	restoreSessionMaxXRangeCalls = 100
	restoreSessionXRangeCount    = 1000
)

// NamespaceProvider is implemented by a SocketStore that knows which namespace it belongs to.
// Adapters that share state between namespaces (such as the Redis stream adapter) use it
// to only deliver packets that belong to their own namespace.
// If the SocketStore doesn't implement it, the main namespace ("/") is assumed.
type NamespaceProvider interface {
	Namespace() string
}

type RedisStreamAdapterOptions struct {
	// The name of the stream. Must be the same on every server of the cluster, including Node.js servers.
	// Default: "socket.io"
	StreamName string
	// The approximate maximum length of the stream (MAXLEN ~). Default: 10000
	MaxLength int64
	// The maximum number of entries read at once. Default: 100
	ReadCount int64
	// The prefix of the keys of persisted sessions. Default: "sio:session:"
	SessionKeyPrefix string
	// How long persisted sessions are kept.
	// Set this to the same value as ServerConfig.ServerConnectionStateRecovery.MaxDisconnectionDuration.
	// Default: 2 minutes
	MaxDisconnectionDuration time.Duration

	// Set this to the same value as ServerConfig.ServerConnectionStateRecovery.Enabled.
	//
	// When enabled, the offset of the packet (the ID of its stream entry) is appended to every event packet
	// (without an acknowledgement), and sessions are persisted to Redis so that they can be restored upon reconnection.
	// When disabled (the default), packets are sent unmodified.
	ConnectionStateRecovery bool

	// The maximum duration of a single blocking XREAD call.
	// This is also the maximum time Close waits for the reader to stop.
	// Default: 1 second.
	BlockDuration time.Duration

	// Called on Redis errors and malformed stream entries.
	// The adapter never terminates the process; it reports the error and keeps going.
	// Default: log the error with the standard logger.
	ErrorHandler func(err error)
}

type RedisStreamAdapter struct {
	mu    sync.Mutex
	rooms map[Room]mapset.Set[SocketID]
	sids  map[SocketID]mapset.Set[Room]

	// The namespace this adapter belongs to.
	nsp string
	// The ID of this adapter in the cluster. Messages published with this ID are ignored when they are read back.
	uid string

	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once

	redisClient redis.Cmdable
	// The adapter's own options. Not to be confused with *BroadcastOptions, which are named opts.
	config RedisStreamAdapterOptions

	sockets SocketStore

	parser parser.Parser
}

func NewRedisStreamAdapterCreator(redisClient redis.Cmdable, config *RedisStreamAdapterOptions) Creator {
	// Work on a copy so that the caller's struct isn't modified.
	cfg := RedisStreamAdapterOptions{}
	if config != nil {
		cfg = *config
	}
	if cfg.StreamName == "" {
		cfg.StreamName = DefaultStreamName
	}
	if cfg.SessionKeyPrefix == "" {
		cfg.SessionKeyPrefix = DefaultSessionKeyPrefix
	}
	if cfg.MaxLength == 0 {
		cfg.MaxLength = DefaultMaxLen
	}
	if cfg.ReadCount == 0 {
		cfg.ReadCount = DefaultReadCount
	}
	if cfg.MaxDisconnectionDuration == 0 {
		cfg.MaxDisconnectionDuration = 2 * time.Minute
	}
	if cfg.BlockDuration <= 0 {
		cfg.BlockDuration = DefaultBlockDuration
	}
	if cfg.ErrorHandler == nil {
		cfg.ErrorHandler = func(err error) {
			log.Printf("sio/adapter/redis-stream: %v", err)
		}
	}

	return func(socketStore SocketStore, parserCreator parser.Creator) Adapter {
		nsp := "/"
		if p, ok := socketStore.(NamespaceProvider); ok {
			nsp = p.Namespace()
		}

		ctx, cancel := context.WithCancel(context.Background())

		a := &RedisStreamAdapter{
			rooms:       make(map[Room]mapset.Set[SocketID]),
			sids:        make(map[SocketID]mapset.Set[Room]),
			nsp:         nsp,
			uid:         randomID(),
			ctx:         ctx,
			cancel:      cancel,
			done:        make(chan struct{}),
			redisClient: redisClient,
			config:      cfg,
			sockets:     socketStore,
			parser:      parserCreator(),
		}

		// Determine the starting point before returning,
		// so that messages published right after the adapter is created are not missed.
		lastID, err := a.lastStreamID()
		if err != nil {
			a.reportError(fmt.Errorf("reading the last stream ID: %w", err))
			lastID = ""
		}

		go a.readLoop(lastID)

		return a
	}
}

// Like randomId in socket.io-adapter: 8 random bytes, hex-encoded.
func randomID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (a *RedisStreamAdapter) reportError(err error) {
	a.config.ErrorHandler(err)
}

// Returns the ID of the last entry of the stream, or "0-0" if the stream is empty or doesn't exist.
func (a *RedisStreamAdapter) lastStreamID() (string, error) {
	entries, err := a.redisClient.XRevRangeN(a.ctx, a.config.StreamName, "+", "-", 1).Result()
	if err != nil {
		return "", err
	}
	if len(entries) == 0 {
		return "0-0", nil
	}
	return entries[0].ID, nil
}

// Sleeps for the given duration. Returns false if the adapter was closed in the meantime.
func (a *RedisStreamAdapter) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-a.ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (a *RedisStreamAdapter) readLoop(lastID string) {
	defer close(a.done)

	backoff := redisStreamMinBackoff
	// Reports the error and waits before the next attempt. Returns false if the adapter was closed meanwhile.
	backoffAfter := func(err error) bool {
		a.reportError(err)
		if !a.sleep(backoff) {
			return false
		}
		backoff *= 2
		if backoff > redisStreamMaxBackoff {
			backoff = redisStreamMaxBackoff
		}
		return true
	}

	for {
		if a.ctx.Err() != nil {
			return
		}

		if lastID == "" {
			id, err := a.lastStreamID()
			if err != nil {
				if a.ctx.Err() != nil || !backoffAfter(fmt.Errorf("reading the last stream ID: %w", err)) {
					return
				}
				continue
			}
			lastID = id
		}

		result, err := a.redisClient.XRead(a.ctx, &redis.XReadArgs{
			Streams: []string{a.config.StreamName},
			Count:   a.config.ReadCount,
			Block:   a.config.BlockDuration,
			ID:      lastID,
		}).Result()
		if err != nil {
			if a.ctx.Err() != nil {
				return
			}
			if errors.Is(err, redis.Nil) {
				// Timeout without new entries.
				backoff = redisStreamMinBackoff
				continue
			}
			if !backoffAfter(fmt.Errorf("reading from stream: %w", err)) {
				return
			}
			continue
		}
		backoff = redisStreamMinBackoff

		for _, stream := range result {
			for _, entry := range stream.Messages {
				lastID = entry.ID
				if err := a.onStreamEntry(entry); err != nil {
					a.reportError(fmt.Errorf("skipping stream entry %s: %w", entry.ID, err))
				}
			}
		}
	}
}

// The fields of a stream entry.
type streamEntry struct {
	uid         string
	nsp         string
	messageType clusterMessageType
	data        string
}

func parseStreamEntry(values map[string]interface{}) (streamEntry, error) {
	var e streamEntry
	field := func(key string) (string, error) {
		raw, ok := values[key]
		if !ok {
			return "", nil
		}
		s, ok := raw.(string)
		if !ok {
			return "", fmt.Errorf("field %q has unexpected type %T", key, raw)
		}
		return s, nil
	}
	var err error
	if e.uid, err = field("uid"); err != nil {
		return e, err
	}
	if e.nsp, err = field("nsp"); err != nil {
		return e, err
	}
	if e.data, err = field("data"); err != nil {
		return e, err
	}
	messageType, err := field("type")
	if err != nil {
		return e, err
	}
	if e.nsp != "" {
		t, err := strconv.Atoi(messageType)
		if err != nil {
			return e, fmt.Errorf("invalid message type %q", messageType)
		}
		e.messageType = clusterMessageType(t)
	}
	return e, nil
}

func (a *RedisStreamAdapter) onStreamEntry(entry redis.XMessage) error {
	e, err := parseStreamEntry(entry.Values)
	if err != nil {
		return err
	}
	// Like @socket.io/redis-streams-adapter, entries without a namespace (not cluster messages) are ignored.
	if e.nsp == "" || e.uid == a.uid || e.nsp != a.nsp {
		return nil
	}

	switch e.messageType {
	case clusterMessageBroadcast:
		data, err := decodeMessageData(e.data)
		if err != nil {
			return err
		}
		if _, withAck := data["requestId"]; withAck {
			// Broadcasts with an acknowledgement are sent with pub/sub, not in the stream.
			return nil
		}
		packet, err := decodeBroadcastPacket(data["packet"])
		if err != nil {
			return err
		}
		opts, err := decodeBroadcastOptions(data["opts"])
		if err != nil {
			return err
		}
		packetData := packet.data
		if a.shouldAddOffset(packet.hasAck, opts.volatile) {
			packetData = append(packetData, entry.ID)
		}
		buffers, err := encodeEventPacket(a.nsp, packetData)
		if err != nil {
			return err
		}
		a.apply(opts.opts, func(socket Socket) {
			a.sockets.SendBuffers(socket.ID(), buffers)
		})

	case clusterMessageSocketsJoin, clusterMessageSocketsLeave:
		data, err := decodeMessageData(e.data)
		if err != nil {
			return err
		}
		opts, err := decodeBroadcastOptions(data["opts"])
		if err != nil {
			return err
		}
		rooms, err := toStringSlice(data["rooms"])
		if err != nil {
			return fmt.Errorf("invalid rooms: %w", err)
		}
		if e.messageType == clusterMessageSocketsJoin {
			a.addSocketsLocally(opts.opts, toRooms(rooms)...)
		} else {
			a.delSocketsLocally(opts.opts, toRooms(rooms)...)
		}

	case clusterMessageDisconnectSockets:
		data, err := decodeMessageData(e.data)
		if err != nil {
			return err
		}
		opts, err := decodeBroadcastOptions(data["opts"])
		if err != nil {
			return err
		}
		close, _ := data["close"].(bool)
		a.disconnectSocketsLocally(opts.opts, close)
	}
	// Other message types are sent with pub/sub by Node.js servers, or are not supported.
	return nil
}

func toRooms(s []string) []Room {
	rooms := make([]Room, len(s))
	for i, room := range s {
		rooms[i] = Room(room)
	}
	return rooms
}

// Like addOffsetIfNecessary in socket.io-adapter.
func (a *RedisStreamAdapter) shouldAddOffset(hasAck, volatile bool) bool {
	return a.config.ConnectionStateRecovery && !hasAck && !volatile
}

// Publishes a message to the stream and returns the ID of its entry (the offset).
func (a *RedisStreamAdapter) publish(messageType clusterMessageType, data map[string]any) (string, error) {
	encoded, err := encodeMessageData(data)
	if err != nil {
		return "", err
	}
	return a.redisClient.XAdd(a.ctx, &redis.XAddArgs{
		Stream: a.config.StreamName,
		MaxLen: a.config.MaxLength,
		Approx: true,
		Values: []any{
			"uid", a.uid,
			"nsp", a.nsp,
			"type", strconv.Itoa(int(messageType)),
			"data", encoded,
		},
	}).Result()
}

func (a *RedisStreamAdapter) ServerCount() int {
	return 1
}

// Close stops reading from the stream. It is safe to call Close multiple times.
// The Redis client is not closed; it is owned by the caller.
func (a *RedisStreamAdapter) Close() {
	a.closeOnce.Do(func() {
		a.cancel()
		<-a.done
	})
}

func (a *RedisStreamAdapter) AddAll(sid SocketID, rooms []Room) {
	a.mu.Lock()
	defer a.mu.Unlock()

	_, ok := a.sids[sid]
	if !ok {
		a.sids[sid] = mapset.NewThreadUnsafeSet[Room]()
	}

	for _, room := range rooms {
		s := a.sids[sid]
		s.Add(room)

		r, ok := a.rooms[room]
		if !ok {
			r = mapset.NewThreadUnsafeSet[SocketID]()
			a.rooms[room] = r
		}
		if !r.Contains(sid) {
			r.Add(sid)
		}
	}
}

func (a *RedisStreamAdapter) Delete(sid SocketID, room Room) {
	a.mu.Lock()
	defer a.mu.Unlock()

	s, ok := a.sids[sid]
	if ok {
		s.Remove(room)
	}

	a.delete(sid, room)
}

func (a *RedisStreamAdapter) delete(sid SocketID, room Room) {
	r, ok := a.rooms[room]
	if ok {
		r.Remove(sid)
		if r.Cardinality() == 0 {
			delete(a.rooms, room)
		}
	}
}

func (a *RedisStreamAdapter) DeleteAll(sid SocketID) {
	a.mu.Lock()
	defer a.mu.Unlock()

	s, ok := a.sids[sid]
	if !ok {
		return
	}

	s.Each(func(room Room) bool {
		a.delete(sid, room)
		return false
	})

	delete(a.sids, sid)
}

// Like ClusterAdapter.broadcast in socket.io-adapter: the packet is published,
// then sent to the local sockets with the offset returned by Redis.
func (a *RedisStreamAdapter) Broadcast(header *parser.PacketHeader, v []any, opts *BroadcastOptions) {
	offset := ""
	if !opts.Flags.Local {
		var err error
		offset, err = a.publishBroadcast(header, v, opts)
		if err != nil {
			// Like the Node.js adapter, the packet is still sent to the local sockets.
			a.reportError(fmt.Errorf("publishing a broadcast: %w", err))
		}
	}

	isEventPacket := header.Type == parser.PacketTypeEvent || header.Type == parser.PacketTypeBinaryEvent
	if offset != "" && isEventPacket && a.shouldAddOffset(header.ID != nil, false) {
		v = append(v, offset)
	}

	// Encode mutates the header (the packet type becomes binary if needed); keep the caller's intact.
	h := *header
	buffers, err := a.parser.Encode(&h, &v)
	if err != nil {
		panic(fmt.Errorf("sio: %w", err))
	}
	a.apply(opts, func(socket Socket) {
		a.sockets.SendBuffers(socket.ID(), buffers)
	})
}

func (a *RedisStreamAdapter) publishBroadcast(header *parser.PacketHeader, v []any, opts *BroadcastOptions) (string, error) {
	// Encode the packet with the parser (so custom JSON serializers and sio.Binary are taken into account),
	// then decode it into plain values that both JSON and MessagePack can represent.
	// Encode modifies the values it's given (binary values are replaced), so it gets copies.
	h := *header
	v = append([]any(nil), v...)
	buffers, err := a.parser.Encode(&h, &v)
	if err != nil {
		return "", err
	}
	packetData, err := decodeEventPacket(buffers)
	if err != nil {
		return "", err
	}

	packet := map[string]any{
		"type": socketIOPacketEvent,
		"data": packetData,
		"nsp":  a.nsp,
	}
	if header.ID != nil {
		packet["id"] = *header.ID
	}
	return a.publish(clusterMessageBroadcast, map[string]any{
		"packet": packet,
		"opts":   encodeBroadcastOptions(opts),
	})
}

// The return value 'sids' must be a thread safe mapset.Set.
func (a *RedisStreamAdapter) Sockets(rooms mapset.Set[Room]) (sids mapset.Set[SocketID]) {
	sids = mapset.NewSet[SocketID]()
	opts := NewBroadcastOptions()
	opts.Rooms = rooms

	a.apply(opts, func(socket Socket) {
		sids.Add(socket.ID())
	})
	return
}

// The return value 'rooms' must be a thread safe mapset.Set.
func (a *RedisStreamAdapter) SocketRooms(sid SocketID) (rooms mapset.Set[Room], ok bool) {
	a.mu.Lock()
	defer a.mu.Unlock()

	s, ok := a.sids[sid]
	if !ok {
		return nil, false
	}

	rooms = mapset.NewSet[Room]()
	s.Each(func(room Room) bool {
		rooms.Add(room)
		return false
	})
	return
}

// Only returns the sockets of the current server.
func (a *RedisStreamAdapter) FetchSockets(opts *BroadcastOptions) (sockets []Socket) {
	a.apply(opts, func(socket Socket) {
		sockets = append(sockets, socket)
	})
	return
}

func (a *RedisStreamAdapter) AddSockets(opts *BroadcastOptions, rooms ...Room) {
	if !opts.Flags.Local {
		_, err := a.publish(clusterMessageSocketsJoin, map[string]any{
			"opts":  encodeBroadcastOptions(opts),
			"rooms": roomsToStringSlice(rooms),
		})
		if err != nil {
			a.reportError(fmt.Errorf("publishing SocketsJoin: %w", err))
		}
	}
	a.addSocketsLocally(opts, rooms...)
}

func (a *RedisStreamAdapter) DelSockets(opts *BroadcastOptions, rooms ...Room) {
	if !opts.Flags.Local {
		_, err := a.publish(clusterMessageSocketsLeave, map[string]any{
			"opts":  encodeBroadcastOptions(opts),
			"rooms": roomsToStringSlice(rooms),
		})
		if err != nil {
			a.reportError(fmt.Errorf("publishing SocketsLeave: %w", err))
		}
	}
	a.delSocketsLocally(opts, rooms...)
}

func (a *RedisStreamAdapter) DisconnectSockets(opts *BroadcastOptions, close bool) {
	if !opts.Flags.Local {
		_, err := a.publish(clusterMessageDisconnectSockets, map[string]any{
			"opts":  encodeBroadcastOptions(opts),
			"close": close,
		})
		if err != nil {
			a.reportError(fmt.Errorf("publishing DisconnectSockets: %w", err))
		}
	}
	a.disconnectSocketsLocally(opts, close)
}

func roomsToStringSlice(rooms []Room) []string {
	s := make([]string, len(rooms))
	for i, room := range rooms {
		s[i] = string(room)
	}
	return s
}

func (a *RedisStreamAdapter) addSocketsLocally(opts *BroadcastOptions, rooms ...Room) {
	a.apply(opts, func(socket Socket) {
		socket.Join(rooms...)
	})
}

func (a *RedisStreamAdapter) delSocketsLocally(opts *BroadcastOptions, rooms ...Room) {
	a.apply(opts, func(socket Socket) {
		for _, room := range rooms {
			socket.Leave(room)
		}
	})
}

func (a *RedisStreamAdapter) disconnectSocketsLocally(opts *BroadcastOptions, close bool) {
	a.apply(opts, func(socket Socket) {
		socket.Disconnect(close)
	})
}

func (a *RedisStreamAdapter) apply(opts *BroadcastOptions, callback func(socket Socket)) {
	a.mu.Lock()

	exceptSids := a.computeExceptSids(opts.Except)

	// If a room was specificed in opts.Rooms,
	// we only use sockets in those rooms.
	// Otherwise (within else), any socket will be used.
	if opts.Rooms.Cardinality() > 0 {
		ids := mapset.NewThreadUnsafeSet[SocketID]()
		opts.Rooms.Each(func(room Room) bool {
			r, ok := a.rooms[room]
			if !ok {
				return false
			}

			r.Each(func(sid SocketID) bool {
				if ids.Contains(sid) || exceptSids.Contains(sid) {
					return false
				}
				socket, ok := a.sockets.Get(sid)
				if ok {
					a.mu.Unlock()
					callback(socket)
					a.mu.Lock()
					ids.Add(sid)
				}
				return false
			})
			return false
		})
	} else {
		for sid := range a.sids {
			if exceptSids.Contains(sid) {
				continue
			}
			socket, ok := a.sockets.Get(sid)
			if ok {
				a.mu.Unlock()
				callback(socket)
				a.mu.Lock()
			}
		}
	}
	a.mu.Unlock()
}

// Beware that the return value 'exceptSids' is thread unsafe.
func (a *RedisStreamAdapter) computeExceptSids(exceptRooms mapset.Set[Room]) (exceptSids mapset.Set[SocketID]) {
	exceptSids = mapset.NewThreadUnsafeSet[SocketID]()

	if exceptRooms.Cardinality() > 0 {
		exceptRooms.Each(func(room Room) bool {
			r, ok := a.rooms[room]
			if ok {
				r.Each(func(sid SocketID) bool {
					exceptSids.Add(sid)
					return false
				})
			}
			return false
		})
	}
	return
}

// Only emits to the current server.
func (a *RedisStreamAdapter) ServerSideEmit(header *parser.PacketHeader, v []any) {}

func (a *RedisStreamAdapter) sessionKey(pid PrivateSessionID) string {
	return a.config.SessionKeyPrefix + string(pid)
}

func (a *RedisStreamAdapter) PersistSession(session *SessionToPersist) {
	if !a.config.ConnectionStateRecovery {
		return
	}
	encoded, err := encodeSession(session)
	if err != nil {
		a.reportError(fmt.Errorf("encoding session: %w", err))
		return
	}
	err = a.redisClient.Set(a.ctx, a.sessionKey(session.PID), encoded, a.config.MaxDisconnectionDuration).Err()
	if err != nil {
		a.reportError(fmt.Errorf("persisting session: %w", err))
	}
}

var streamIDRegexp = regexp.MustCompile(`^[0-9]+-[0-9]+$`)

// Returns the smallest stream ID that is greater than the given one,
// so that XRANGE excludes the entry with the given ID (works on all Redis versions).
func nextStreamID(id string) (string, error) {
	ms, seq, found := strings.Cut(id, "-")
	if !found {
		return "", fmt.Errorf("invalid stream ID: %q", id)
	}
	msN, err := strconv.ParseUint(ms, 10, 64)
	if err != nil {
		return "", fmt.Errorf("invalid stream ID: %q", id)
	}
	seqN, err := strconv.ParseUint(seq, 10, 64)
	if err != nil {
		return "", fmt.Errorf("invalid stream ID: %q", id)
	}
	if seqN == ^uint64(0) {
		return strconv.FormatUint(msN+1, 10) + "-0", nil
	}
	return ms + "-" + strconv.FormatUint(seqN+1, 10), nil
}

// Like restoreSession in @socket.io/redis-streams-adapter. The offset is the ID of a stream entry.
func (a *RedisStreamAdapter) RestoreSession(pid PrivateSessionID, offset string) (session *SessionToPersist, ok bool) {
	if !a.config.ConnectionStateRecovery || !streamIDRegexp.MatchString(offset) {
		return nil, false
	}

	// GET and DEL in a transaction, like the Node.js adapter (GETDEL needs Redis 6.2).
	var getCmd *redis.StringCmd
	var rangeCmd *redis.XMessageSliceCmd
	_, err := a.redisClient.TxPipelined(a.ctx, func(pipe redis.Pipeliner) error {
		getCmd = pipe.Get(a.ctx, a.sessionKey(pid))
		pipe.Del(a.ctx, a.sessionKey(pid))
		// The entry the client received last must still exist, otherwise some packets may have been lost.
		rangeCmd = pipe.XRange(a.ctx, a.config.StreamName, offset, offset)
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		a.reportError(fmt.Errorf("restoring session: %w", err))
		return nil, false
	}
	rawSession, err := getCmd.Result()
	if err != nil {
		return nil, false
	}
	if entries, err := rangeCmd.Result(); err != nil || len(entries) == 0 {
		return nil, false
	}

	session, err = decodeSession(rawSession)
	if err != nil {
		a.reportError(fmt.Errorf("decoding session: %w", err))
		return nil, false
	}

	var missedPackets []*PersistedPacket
	lastID := offset
	for i := 0; i < restoreSessionMaxXRangeCalls; i++ {
		start, err := nextStreamID(lastID)
		if err != nil {
			a.reportError(err)
			return nil, false
		}
		entries, err := a.redisClient.XRangeN(a.ctx, a.config.StreamName, start, "+", restoreSessionXRangeCount).Result()
		if err != nil {
			a.reportError(fmt.Errorf("reading missed packets: %w", err))
			return nil, false
		}
		if len(entries) == 0 {
			break
		}
		for _, entry := range entries {
			lastID = entry.ID
			packet, err := a.missedPacket(entry, session.Rooms)
			if err != nil {
				a.reportError(fmt.Errorf("skipping stream entry %s: %w", entry.ID, err))
				continue
			}
			if packet != nil {
				missedPackets = append(missedPackets, packet)
			}
		}
	}

	session.MissedPackets = missedPackets
	return session, true
}

// Returns the packet of the entry if the session missed it, nil otherwise.
func (a *RedisStreamAdapter) missedPacket(entry redis.XMessage, sessionRooms []Room) (*PersistedPacket, error) {
	e, err := parseStreamEntry(entry.Values)
	if err != nil {
		return nil, err
	}
	if e.nsp != a.nsp || e.messageType != clusterMessageBroadcast {
		return nil, nil
	}
	data, err := decodeMessageData(e.data)
	if err != nil {
		return nil, err
	}
	if _, withAck := data["requestId"]; withAck {
		return nil, nil
	}
	packet, err := decodeBroadcastPacket(data["packet"])
	if err != nil {
		return nil, err
	}
	opts, err := decodeBroadcastOptions(data["opts"])
	if err != nil {
		return nil, err
	}
	if packet.hasAck || opts.volatile || !shouldIncludePacket(sessionRooms, opts.opts) {
		return nil, nil
	}

	buffers, err := encodeEventPacket(a.nsp, append(packet.data, entry.ID))
	if err != nil {
		return nil, err
	}
	return &PersistedPacket{
		ID:          entry.ID,
		Opts:        opts.opts,
		Header:      &parser.PacketHeader{Type: parser.PacketTypeEvent, Namespace: a.nsp},
		EncodedData: buffers,
	}, nil
}
