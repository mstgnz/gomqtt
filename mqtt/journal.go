package mqtt

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"sync"
	"time"
)

const (
	journalFlush      = time.Second // longest wait before a change is stored
	journalBatch      = 1000        // changes in one transaction
	journalBatchBytes = 8 << 20
)

// MessageKey names one message of one session.
type MessageKey struct {
	ClientID string
	Seq      int64
}

type change struct {
	message SessionMessage
	remove  bool
	fresh   bool // the store has never seen the message, so a removal needs no write
}

// journal copies the messages of persistent sessions to the store. It keeps only the last change
// of a message, so one that is acknowledged at once is never written. A kill loses the changes
// since the last flush. A nil journal does nothing.
type journal struct {
	store SessionStore

	// writing is held during a batch and during the end of a session, so that no message is
	// written into a later session with the same client ID. It is taken before mu.
	writing sync.Mutex

	mu      sync.Mutex // protects pending
	pending map[string]map[int64]change

	start sync.Once
	ended chan struct{} // tells run to stop
	done  chan struct{}
}

func newJournal(store SessionStore) *journal {
	return &journal{store: store, pending: make(map[string]map[int64]change), ended: make(chan struct{}), done: make(chan struct{})}
}

func (j *journal) put(key MessageKey, c change) {
	changes := j.pending[key.ClientID]
	if changes == nil {
		changes = make(map[int64]change)
		j.pending[key.ClientID] = changes
	}
	changes[key.Seq] = c
}

// save keeps the current state of a message. first is true for its first save.
func (j *journal) save(m SessionMessage, first bool) {
	if j == nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	j.put(MessageKey{m.ClientID, m.Seq}, change{message: m, fresh: first || j.pending[m.ClientID][m.Seq].fresh})
}

func (j *journal) remove(key MessageKey) {
	if j == nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.pending[key.ClientID][key.Seq].fresh {
		j.put(key, change{remove: true})
		return
	}
	delete(j.pending[key.ClientID], key.Seq)
	if len(j.pending[key.ClientID]) == 0 {
		delete(j.pending, key.ClientID)
	}
}

// endSession deletes a stored session. end runs after the deletion, before anything else is
// written. With force it also runs when the deletion fails.
func (j *journal) endSession(clientID string, force bool, end func()) error {
	j.writing.Lock()
	defer j.writing.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	err := j.store.DeleteSession(ctx, clientID)
	if err != nil && !force {
		return err
	}
	end()
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.pending, clientID)
	return err
}

// run writes the changes until stop.
func (j *journal) run() {
	defer close(j.done)
	ticker := time.NewTicker(journalFlush)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if err := j.flush(); err != nil {
				slog.Error("session messages not stored yet, trying again", "error", err)
			}
		case <-j.ended:
			if err := j.flush(); err != nil {
				slog.Error("session messages lost", "error", err)
			}
			return
		}
	}
}

// stop writes what is left. Without an earlier run it does the same.
func (j *journal) stop() {
	if j == nil {
		return
	}
	close(j.ended)
	j.start.Do(func() { go j.run() })
	<-j.done
}

// flush writes batches until nothing is left. A failed batch stays for the next try.
func (j *journal) flush() error {
	for {
		if more, err := j.writeBatch(); err != nil || !more {
			return err
		}
	}
}

func (j *journal) writeBatch() (more bool, err error) {
	j.writing.Lock()
	defer j.writing.Unlock()
	batch := j.take()
	if len(batch) == 0 {
		return false, nil
	}
	if left, err := j.write(batch); err != nil {
		j.putBack(left)
		return false, err
	}
	return true, nil
}

// write returns the changes that are not stored after an error. When the store refuses the batch,
// write halves it until the refused message is alone, and drops only that one.
func (j *journal) write(batch map[MessageKey]change) (left map[MessageKey]change, err error) {
	var save []SessionMessage
	var remove []MessageKey
	for key, c := range batch {
		if c.remove {
			remove = append(remove, key)
		} else {
			save = append(save, c.message)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	err = j.store.ChangeMessages(ctx, save, remove)
	cancel()
	switch {
	case err == nil:
		return nil, nil
	case !errors.Is(err, ErrRefused):
		return batch, err
	case len(batch) == 1:
		for key := range batch {
			slog.Error("the store refuses a session message, it stays in memory only", "client", key.ClientID, "error", err)
		}
		return nil, nil
	}
	first, second := make(map[MessageKey]change), make(map[MessageKey]change)
	for key, c := range batch {
		if len(first) < len(batch)/2 {
			first[key] = c
		} else {
			second[key] = c
		}
	}
	if left, err = j.write(first); err != nil {
		maps.Copy(second, left)
		return second, err
	}
	return j.write(second)
}

func (j *journal) take() map[MessageKey]change {
	j.mu.Lock()
	defer j.mu.Unlock()
	batch := make(map[MessageKey]change)
	bytes := 0
	for clientID, changes := range j.pending {
		for seq, c := range changes {
			if len(batch) == journalBatch || bytes > journalBatchBytes {
				return batch
			}
			batch[MessageKey{clientID, seq}] = c
			bytes += len(c.message.Message.Topic) + len(c.message.Message.Payload) + len(c.message.Message.Properties)
			delete(changes, seq)
		}
		delete(j.pending, clientID)
	}
	return batch
}

// putBack keeps newer changes. The failed batch may still be in the store, so nothing of it is
// fresh any more.
func (j *journal) putBack(batch map[MessageKey]change) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for key, c := range batch {
		if newer, ok := j.pending[key.ClientID][key.Seq]; ok {
			c = newer
		}
		c.fresh = false
		j.put(key, c)
	}
}
