package transport

import "time"

// The maximum duration of establishing the connection of a client transport
// (dialing and, for WebSocket, the HTTP upgrade). Without it, dialing a WebTransport
// (QUIC) endpoint that doesn't answer never returns.
const DialTimeout = 20 * time.Second
