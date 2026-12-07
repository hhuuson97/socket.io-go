package sio

import "github.com/hhuuson97/socket.io-go/internal/sync"

// serialQueue runs functions one at a time, in the order they were added.
//
// Received packets are handled through a serialQueue (one per namespace and connection),
// so that event handlers are called in the order the events were sent.
// A goroutine runs only while there are functions to run.
type serialQueue struct {
	mu      sync.Mutex
	queue   []func()
	running bool
}

func (q *serialQueue) add(f func()) {
	q.mu.Lock()
	q.queue = append(q.queue, f)
	if q.running {
		q.mu.Unlock()
		return
	}
	q.running = true
	q.mu.Unlock()
	go q.run()
}

func (q *serialQueue) run() {
	for {
		q.mu.Lock()
		if len(q.queue) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		f := q.queue[0]
		q.queue[0] = nil
		q.queue = q.queue[1:]
		q.mu.Unlock()
		f()
	}
}

// serialQueues holds a serialQueue per key.
type serialQueues struct {
	mu     sync.Mutex
	queues map[string]*serialQueue
}

func (q *serialQueues) add(key string, f func()) {
	q.mu.Lock()
	if q.queues == nil {
		q.queues = make(map[string]*serialQueue)
	}
	queue, ok := q.queues[key]
	if !ok {
		queue = new(serialQueue)
		q.queues[key] = queue
	}
	q.mu.Unlock()
	queue.add(f)
}
