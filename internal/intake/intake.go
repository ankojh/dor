// Package intake holds Dor's news-intake pause switch.
//
// While intake is paused:
//   - fetchers stop publishing new raw articles (items are not marked seen, so
//     feeds re-offer them after resume);
//   - jev calls are refused by the budget, so anything already in flight takes
//     the deterministic fallback and no model money is spent;
//   - the publisher stops expiring and cooling stories, so the globe, its
//     stories and relationships stay exactly as they were.
//
// The switch is persisted in the non-expiring `publisher` KV bucket, so a
// paused stack stays paused across restarts, and every process re-reads it
// every few seconds so a split deployment converges.
package intake

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// KVKey is the record key inside the publisher bucket. It is outside the
// v2./chunk./stage. prefixes that Start fresh purges, so a reset keeps it.
const KVKey = "control.intake"

const refreshInterval = 3 * time.Second

// Record is the persisted switch.
type Record struct {
	Paused    bool  `json:"paused"`
	UpdatedAt int64 `json:"updated_at"`
}

var (
	paused    atomic.Bool
	lastLocal atomic.Int64 // unix nanos of the last Set in this process
	mu        sync.Mutex
	kv        jetstream.KeyValue
)

// Paused reports whether news intake is paused in this process.
func Paused() bool { return paused.Load() }

// Set changes the switch and persists it when a KV bucket is bound.
func Set(ctx context.Context, value bool) error {
	lastLocal.Store(time.Now().UnixNano())
	paused.Store(value)
	mu.Lock()
	store := kv
	mu.Unlock()
	if store == nil {
		return nil
	}
	return save(ctx, store, value)
}

// Bind loads the persisted switch from store and keeps this process in sync
// with it until ctx ends. forcePaused (the --intake-paused flag) pauses and
// persists before anything is fetched.
func Bind(ctx context.Context, store jetstream.KeyValue, forcePaused bool, log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	mu.Lock()
	kv = store
	mu.Unlock()
	if forcePaused {
		paused.Store(true)
		if err := save(ctx, store, true); err != nil {
			log.Warn("intake: could not persist paused state", "err", err)
		}
	} else if rec, ok := load(ctx, store); ok {
		paused.Store(rec.Paused)
	}
	if paused.Load() {
		log.Info("news intake paused: no new articles and no jev calls; stored stories stay on the globe")
	}
	go func() {
		ticker := time.NewTicker(refreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// A read racing a local Set could carry the old value; let a
				// fresh local change settle before adopting the stored one.
				if time.Since(time.Unix(0, lastLocal.Load())) < 2*refreshInterval {
					continue
				}
				if rec, ok := load(ctx, store); ok && rec.Paused != paused.Load() {
					paused.Store(rec.Paused)
					log.Info("news intake switch changed", "paused", rec.Paused)
				}
			}
		}
	}()
}

func load(ctx context.Context, store jetstream.KeyValue) (Record, bool) {
	getCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	entry, err := store.Get(getCtx, KVKey)
	if err != nil {
		return Record{}, false
	}
	var rec Record
	if err := json.Unmarshal(entry.Value(), &rec); err != nil {
		return Record{}, false
	}
	return rec, true
}

func save(ctx context.Context, store jetstream.KeyValue, value bool) error {
	data, err := json.Marshal(Record{Paused: value, UpdatedAt: time.Now().Unix()})
	if err != nil {
		return err
	}
	putCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := store.Put(putCtx, KVKey, data); err != nil {
		return errors.Join(errors.New("intake: persist switch"), err)
	}
	return nil
}
