# Socket.IO - Go

This is a [Socket.IO](https://socket.io) library for Go.

## Caveats & incompatibilities

- When doing a server side emit, ack callback cannot be given.
- Dynamic namespaces feature is not supported.
- The Redis stream adapter only uses the stream: broadcasts with an acknowledgement, `FetchSockets`, `ServerSideEmit` and `ServerCount` don't go across servers (see [Redis stream adapter](#redis-stream-adapter)).

### Compatibility table

The least supported Socket.IO version is 3.0. If you have an older version of Socket.IO in your other projects, please consider upgrading your dependencies.

| JavaScript Socket.IO version | Socket.IO protocol revision | Engine.IO protocol revision | socket.io-go version |
| ---------------------------- | --------------------------- | --------------------------- | -------------------- |
| 0.9.x                        | 1, 2                        | 1, 2                        | Not supported        |
| 1.x, 2.x                     | 3, 4                        | 3                           | Not supported        |
| 3.x, 4.x                     | 5                           | 4                           | 0.x                  |

## Q&A and troubleshooting

### Should I use Socket.IO?

While writing this package, I noticed that Socket.IO is a very complicated and bloated library. As of writing (2024), WebSocket is a very feasible option. In my opinion, one should prefer to use WebSocket if features specific to Socket.IO (e.g. timeout, reconnection, adapter) are not needed.

### Sometimes Socket.IO doesn't notice when the network connection is down.

Try reducing pingInterval and pingTimeout.

## Guide

See the [examples](examples) directory for the chat example. See [pkg.go.dev](https://pkg.go.dev/github.com/hhuuson97/socket.io-go) for documentation.

### Reserved events

The names below should not be used as event names (`Emit` and `OnEvent`). Otherwise, panic will occur.

```
connect
connect_error
disconnect
disconnecting

open
error
ping

close
reconnect
reconnect_attempt
reconnect_error
reconnect_failed
```

### Transports

If you are a contributor, please see: [Developing a Transport](CONTRIBUTING.md#developing-a-transport)

### JSON

JSON serialization is highly customizable. Under the `parser/json/serializer` directory there are different packages for JSON serialization:

| Name                                        | Description                                               | Usage                                      |
| ------------------------------------------- | --------------------------------------------------------- | ------------------------------------------ |
| `stdjson`                                   | stdlib's `encoding/json`. This is the default serializer. | [README.md](parser/json/serializer/stdjson/README.md) |
| [go-json](https://github.com/goccy/go-json) |                                                           | [README.md](parser/json/serializer/go-json/README.md) |
| [sonic](https://github.com/bytedance/sonic) |                                                           | [README.md](parser/json/serializer/sonic/README.md)   |
| `fast`                                      | Conditionally uses sonic or go-json.                      | [README.md](parser/json/serializer/fast/README.md)    |

### Redis stream adapter

To run several servers behind a load balancer, share packets between them through a Redis stream.

The adapter uses the format of [@socket.io/redis-streams-adapter](https://github.com/socketio/socket.io-redis-streams-adapter) (0.3.x), so socket.io-go servers and Node.js servers can be part of the same cluster. The defaults are the same (stream `socket.io`, session keys `sio:session:<pid>`); Node.js servers must use a single stream (`streamCount: 1`, the default).

```go
redisClient := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

config := &sio.ServerConfig{
    AdapterCreator: adapter.NewRedisStreamAdapterCreator(redisClient, &adapter.RedisStreamAdapterOptions{
        // Must match ServerConnectionStateRecovery.Enabled.
        ConnectionStateRecovery:  true,
        MaxDisconnectionDuration: 2 * time.Minute,
    }),
}
config.ServerConnectionStateRecovery.Enabled = true
config.ServerConnectionStateRecovery.MaxDisconnectionDuration = 2 * time.Minute
```

- Broadcasts (`Emit`, `To(room).Emit`, ...), `SocketsJoin`, `SocketsLeave` and `DisconnectSockets` reach the clients of every server, Go and Node.js.
- With connection state recovery, the offset of a packet is the ID of its stream entry. A session persisted by any server (Go or Node.js) can be restored by any other server.
- Broadcasts with an acknowledgement, `FetchSockets`, `ServerSideEmit` and `ServerCount` only act on the current server (Node.js servers use Redis pub/sub for these, which this adapter doesn't implement).
- `Server.Close` stops the adapter. The Redis client is not closed; it belongs to the caller.

See [examples/chat_redis_stream](examples/chat_redis_stream) for a complete example.

## Contributing

Contributions are very welcome. Please read [this page](CONTRIBUTING.md).

### Tests

```sh
make test           # Unit tests
make test-interop   # Interoperability tests against the official JavaScript client (needs Node.js >= 18.15)
```

The interoperability tests ([interop](interop)) start socket.io-go servers sharing a Redis stream adapter, and run test cases written with [socket.io-client](https://www.npmjs.com/package/socket.io-client) against them: acknowledgements, binary data, both transports, broadcasts and rooms across servers, namespace isolation and connection state recovery (on the same and on another server). They use an in-process [miniredis](https://github.com/alicebob/miniredis) unless `REDIS_ADDR` is set.

They also test the Go client against a server built with the official [socket.io](https://www.npmjs.com/package/socket.io) package ([interop/js/server.mjs](interop/js/server.mjs)), and a cluster made of a socket.io-go server and a Node.js server using [@socket.io/redis-streams-adapter](https://www.npmjs.com/package/@socket.io/redis-streams-adapter) on the same Redis stream ([interop/js/cluster.test.mjs](interop/js/cluster.test.mjs)): broadcasts (including binary data), rooms, `socketsJoin`, `disconnectSockets`, namespace isolation and connection state recovery in both directions.
