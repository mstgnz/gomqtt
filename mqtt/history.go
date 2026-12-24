package mqtt

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultBatchSize = 100
	historyQueue     = 10_000
	historyFlush     = time.Second // longest wait before a message is stored
)

// history stores published messages in batches, so that a slow database does not slow down the
// broker. When the database is too slow for long, messages are missing in the history only.
type history struct {
	store   MessageStore
	size    int
	queue   chan Message
	dropped atomic.Int64
	done    chan struct{}

	mu     sync.RWMutex // closed and the close of queue; add may run during stop
	closed bool
}

func startHistory(store MessageStore, size int) *history {
	h := &history{store: store, size: size, queue: make(chan Message, historyQueue), done: make(chan struct{})}
	go h.run()
	return h
}

func (h *history) add(m Message) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return
	}
	select {
	case h.queue <- m:
	default:
		h.dropped.Add(1)
	}
}

func (h *history) run() {
	defer close(h.done)
	ticker := time.NewTicker(historyFlush)
	defer ticker.Stop()
	batch := make([]Message, 0, h.size)
	flush := func() {
		if n := h.dropped.Swap(0); n > 0 {
			slog.Error("history queue was full, messages are missing in the history", "count", n)
		}
		if len(batch) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
		defer cancel()
		if err := h.store.StoreMessages(ctx, batch); err != nil {
			slog.Error("messages are missing in the history", "count", len(batch), "error", err)
		}
		clear(batch) // free the payloads
		batch = batch[:0]
	}
	for {
		select {
		case m, open := <-h.queue:
			if !open {
				flush()
				return
			}
			if batch = append(batch, m); len(batch) == h.size {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// stop stores what is left.
func (h *history) stop() {
	h.mu.Lock()
	if !h.closed {
		h.closed = true
		close(h.queue)
	}
	h.mu.Unlock()
	<-h.done
}
