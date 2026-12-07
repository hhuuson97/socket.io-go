package polling

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/hhuuson97/socket.io-go/internal/sync"

	"github.com/hhuuson97/socket.io-go/engine.io/parser"
	"github.com/hhuuson97/socket.io-go/engine.io/transport"
)

type ClientTransport struct {
	sid             string
	protocolVersion int
	url             *url.URL
	initialPacket   *parser.Packet

	requestHeader *transport.RequestHeader
	httpClient    *http.Client

	callbacks *transport.Callbacks
	pollExit  chan any
	exitOnce  sync.Once
	// Separate from exitOnce: the transport can be closed while it is being discarded
	// (e.g. the socket is closed during an upgrade), and the server must be told.
	once sync.Once

	// Closed when Run returns.
	runDone chan struct{}
	running atomic.Bool
}

// The maximum duration Discard waits for the poll in progress to complete.
// The server ends it quickly by sending a NOOP packet when it receives the upgrade probe.
const discardTimeout = 5 * time.Second

func NewClientTransport(
	callbacks *transport.Callbacks,
	protocolVersion int,
	url url.URL,
	requestHeader *transport.RequestHeader,
	httpClient *http.Client,
) *ClientTransport {
	return &ClientTransport{
		protocolVersion: protocolVersion,
		url:             &url,
		requestHeader:   requestHeader,
		httpClient:      httpClient,
		callbacks:       callbacks,
		pollExit:        make(chan any),
		runDone:         make(chan struct{}),
	}
}

func (t *ClientTransport) Name() string { return "polling" }

func (t *ClientTransport) Handshake() (hr *parser.HandshakeResponse, err error) {
	packets, err := t.poll()
	if err != nil {
		return nil, err
	}

	if len(packets) < 1 {
		err = fmt.Errorf("polling: expected at least 1 packet")
		return
	}

	p := packets[0]
	hr, err = parser.ParseHandshakeResponse(p)
	if err != nil {
		return nil, err
	}

	t.sid = hr.SID
	pingInterval := hr.GetPingInterval()
	pingTimeout := hr.GetPingTimeout()

	// If this is a http.Transport, set the timeout
	ht, ok := t.httpClient.Transport.(*http.Transport)
	if ok {
		// Maximum time to wait for a HTTP response.
		ht.ResponseHeaderTimeout = pingInterval + pingTimeout
		// Add a reasonable time (10 seconds) so that even if PollTimeout is reached, we can still read the HTTP response.
		ht.ResponseHeaderTimeout += 10 * time.Second
	}

	if len(packets) == 2 {
		// Save the initial packet. It will be handled later on.
		t.initialPacket = packets[1]
	}

	return
}

func (t *ClientTransport) Run() {
	t.running.Store(true)
	defer close(t.runDone)

	if t.initialPacket != nil {
		t.callbacks.OnPacket(t.initialPacket)
		// Set to nil for garbage collection.
		t.initialPacket = nil
	}

	for {
		select {
		case <-t.pollExit:
			return
		default:
			packets, err := t.poll()
			if err != nil {
				t.close(err)
				return
			}
			t.callbacks.OnPacket(packets...)
		}
	}
}

func (t *ClientTransport) newRequest(method string, body io.Reader, contentLength int) (*http.Request, error) {
	req, err := http.NewRequest(method, t.url.String(), body)
	if err != nil {
		return nil, err
	}

	if body != nil {
		req.Header.Set("Content-Type", "text/plain; charset=UTF-8")
		req.Header.Set("Content-Length", strconv.Itoa(contentLength))
	}

	req.Header.Set("Accept", "*/*")
	req.Header.Set("Accept-Encoding", "gzip")

	h := t.requestHeader.Header()
	for k, v := range h {
		for _, s := range v {
			req.Header.Set(k, s)
		}
	}

	q := req.URL.Query()
	q.Set("transport", "polling")
	q.Set("EIO", strconv.Itoa(t.protocolVersion))

	if t.sid != "" {
		q.Set("sid", t.sid)
	}

	req.URL.RawQuery = q.Encode()
	return req, nil
}

func (t *ClientTransport) poll() ([]*parser.Packet, error) {
	req, err := t.newRequest("GET", nil, 0)
	if err != nil {
		return nil, err
	}

	resp, err := t.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("polling: non-200 HTTP response received. response code: %d", resp.StatusCode)
	}

	r, err := compressedReader(resp)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return parser.DecodePayloads(r)
}

func (t *ClientTransport) Send(packets ...*parser.Packet) {
	buf := bytes.Buffer{}
	buf.Grow(parser.EncodedPayloadsLen(packets...))

	err := parser.EncodePayloads(&buf, packets...)
	if err != nil {
		t.close(err)
		return
	}

	req, err := t.newRequest("POST", &buf, buf.Len())
	if err != nil {
		t.close(err)
		return
	}

	resp, err := t.httpClient.Do(req)
	if err != nil {
		t.close(err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.close(fmt.Errorf("polling: non-200 HTTP response received. response code: %d", resp.StatusCode))
		return
	}

	r, err := compressedReader(resp)
	if err != nil {
		t.close(err)
		return
	}
	defer r.Close()

	// Rapidly read the response body without heap allocation.
	var respBody [2]byte
	r.Read(respBody[:])

	rWeOk := respBody[0] == 'o' && respBody[1] == 'k'
	if !rWeOk {
		t.close(fmt.Errorf("polling: invalid response received"))
		return
	}
}

// Discard stops polling. Like pausing the polling transport in the JS client before an upgrade,
// it waits until the poll in progress has completed and its packets have been handled:
// the server may send packets (and, once it receives the upgrade packet, a CLOSE packet)
// in the response of that poll.
func (t *ClientTransport) Discard() {
	t.exitPolling()

	if !t.running.Load() {
		return
	}
	select {
	case <-t.runDone:
	case <-time.After(discardTimeout):
	}
}

func (t *ClientTransport) close(err error) {
	t.once.Do(func() {
		defer t.callbacks.OnClose(t.Name(), err)
		t.exitPolling()

		p, err := parser.NewPacket(parser.PacketTypeClose, false, nil)
		if err == nil {
			go t.Send(p)
		}
	})
}

func (t *ClientTransport) exitPolling() {
	t.exitOnce.Do(func() { close(t.pollExit) })
}

func (t *ClientTransport) Close() {
	t.close(nil)
}
