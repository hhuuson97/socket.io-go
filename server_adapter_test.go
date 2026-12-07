package sio

import (
	"sync/atomic"
	"testing"

	"github.com/hhuuson97/socket.io-go/adapter"
	"github.com/hhuuson97/socket.io-go/parser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type closeTrackingAdapter struct {
	adapter.Adapter
	namespace string
	closed    *atomic.Int32
}

func (a *closeTrackingAdapter) Close() {
	a.closed.Add(1)
	a.Adapter.Close()
}

func TestServerCloseClosesAdaptersAndPassesNamespace(t *testing.T) {
	var closed atomic.Int32
	var adapters []*closeTrackingAdapter
	inMemory := adapter.NewInMemoryAdapterCreator()

	io := NewServer(&ServerConfig{
		AdapterCreator: func(socketStore adapter.SocketStore, parserCreator parser.Creator) adapter.Adapter {
			p, ok := socketStore.(adapter.NamespaceProvider)
			require.True(t, ok, "the socket store passed to adapters must implement adapter.NamespaceProvider")
			a := &closeTrackingAdapter{
				Adapter:   inMemory(socketStore, parserCreator),
				namespace: p.Namespace(),
				closed:    &closed,
			}
			adapters = append(adapters, a)
			return a
		},
	})
	io.Of("/")
	io.Of("/admin")

	require.Len(t, adapters, 2)
	assert.ElementsMatch(t, []string{"/", "/admin"}, []string{adapters[0].namespace, adapters[1].namespace})

	require.NoError(t, io.Close())
	assert.Equal(t, int32(2), closed.Load())
}
