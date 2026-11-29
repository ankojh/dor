package newsreset

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"
	"google.golang.org/protobuf/proto"

	"github.com/ankojh/dor/internal/bus"
	"github.com/ankojh/dor/internal/live"
	"github.com/ankojh/dor/internal/maintenance"
	"github.com/ankojh/dor/internal/pb/dorv1"
	"github.com/ankojh/dor/internal/publication"
)

const Key = "news.reset"

type Journal struct {
	ID       string `json:"id"`
	Cutoff   int64  `json:"cutoff"`
	State    string `json:"state"`
	Error    string `json:"error,omitempty"`
	Baseline bool   `json:"baseline"`
	Seq      uint64 `json:"seq"`
	Raw      uint64 `json:"raw"`
	Ordinal  uint64 `json:"ordinal"`
}

func Read(ctx context.Context, b *bus.Bus) (Journal, error) {
	kv, err := b.KV(ctx, bus.KVBucketPublisher)
	if err != nil {
		return Journal{}, err
	}
	entry, err := kv.Get(ctx, Key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return Journal{}, nil
	}
	if err != nil {
		return Journal{}, err
	}
	var journal Journal
	if err := json.Unmarshal(entry.Value(), &journal); err != nil {
		return journal, err
	}
	if journal.ID == "" || journal.Cutoff <= 0 || (journal.State != "pending" && journal.State != "failed" && journal.State != "done") {
		return journal, errors.New("invalid news reset journal")
	}
	return journal, nil
}

func save(ctx context.Context, b *bus.Bus, journal Journal) error {
	kv, err := b.KV(ctx, bus.KVBucketPublisher)
	if err != nil {
		return err
	}
	data, err := json.Marshal(journal)
	if err != nil {
		return err
	}
	_, err = kv.Put(ctx, Key, data)
	return err
}

func Request(ctx context.Context, b *bus.Bus) (Journal, error) {
	if !b.Embedded() {
		return Journal{}, errors.New("Start fresh is only available when Dor runs as a single process")
	}
	kv, err := b.KV(ctx, bus.KVBucketPublisher)
	if err != nil {
		return Journal{}, err
	}
	gate, err := maintenance.ReadGate(ctx, kv)
	if err != nil {
		return Journal{}, err
	}
	if !gate.Serving() {
		return Journal{}, errors.New("finish the active maintenance operation before starting fresh")
	}
	previous, err := Read(ctx, b)
	if err != nil {
		return previous, err
	}
	if previous.ID != "" && previous.State != "done" {
		return previous, nil
	}
	journal := Journal{ID: nuid.Next(), Cutoff: time.Now().UTC().Unix(), State: "pending"}
	return journal, save(ctx, b, journal)
}

func Resume(ctx context.Context, b *bus.Bus, clearSQL func(context.Context) error) (resultErr error) {
	journal, err := Read(ctx, b)
	if err != nil || journal.ID == "" || journal.State == "done" {
		return err
	}
	if !b.Embedded() {
		return errors.New("Start fresh is only available when Dor runs as a single process")
	}
	defer func() {
		if resultErr != nil {
			journal.State, journal.Error = "failed", resultErr.Error()
			failureCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resultErr = errors.Join(resultErr, save(failureCtx, b, journal))
		}
	}()
	if clearSQL == nil {
		return errors.New("news reset requires Postgres")
	}
	kv, err := b.KV(ctx, bus.KVBucketPublisher)
	if err != nil {
		return err
	}
	if !journal.Baseline {
		if entry, err := kv.Get(ctx, publication.RootKey); err == nil {
			root, err := publication.DecodeRoot(entry.Value())
			if err != nil {
				return err
			}
			journal.Seq, journal.Raw, journal.Ordinal = root.Seq, root.Raw, root.Head
			if root.Pending != nil {
				authority := publication.New(kv, "", 0, 1<<20)
				data, err := authority.ReadBlob(ctx, root.Pending.Blob)
				if err != nil { return err }
				var pending publication.Record
				if err := publication.Decode(data, &pending); err != nil { return err }
				end, _, err := pending.End()
				if err != nil { return err }
				journal.Seq = max(journal.Seq, end)
				journal.Ordinal = max(journal.Ordinal, root.Pending.Ordinal, pending.Ordinal)
			}
		} else if !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		stream, err := b.JS().Stream(ctx, bus.StreamDelta)
		if err != nil {
			return err
		}
		info, err := stream.Info(ctx)
		if err != nil {
			return err
		}
		journal.Raw = max(journal.Raw, info.State.LastSeq)
		if info.State.Msgs > 0 {
			tail, err := stream.GetLastMsgForSubject(ctx, bus.SubjectDeltaOut)
			if err != nil { return err }
			var batch dorv1.DeltaBatch
			if err := proto.Unmarshal(tail.Data, &batch); err != nil { return fmt.Errorf("decode reset DELTA tail: %w", err) }
			for _, delta := range batch.Deltas {
				if delta != nil { journal.Seq = max(journal.Seq, delta.Seq) }
			}
		}
		floor, _, err := maintenance.ReadFloor(ctx, kv)
		if err != nil {
			return err
		}
		journal.Seq = max(journal.Seq, floor.MinimumResumeSeq) + 1
		journal.Ordinal++
		journal.Baseline = true
		if err := save(ctx, b, journal); err != nil {
			return err
		}
	}
	if err := clearSQL(ctx); err != nil {
		return err
	}
	for _, name := range bus.StreamOrder() {
		stream, err := b.JS().Stream(ctx, name)
		if err != nil {
			return err
		}
		if err := stream.Purge(ctx); err != nil {
			return fmt.Errorf("purge %s: %w", name, err)
		}
	}
	for _, name := range []string{bus.KVBucketLiveState, bus.KVBucketJoins, bus.KVBucketAlertDelivery, bus.KVBucketEvalPending} {
		bucket, err := b.KV(ctx, name)
		if err != nil {
			return err
		}
		if err := purgeKeys(ctx, bucket, func(string) bool { return true }); err != nil {
			return err
		}
	}
	if err := purgeKeys(ctx, kv, func(key string) bool {
		return strings.HasPrefix(key, "v2.") || strings.HasPrefix(key, "chunk.") || strings.HasPrefix(key, "stage.")
	}); err != nil {
		return err
	}
	state := publication.NewState(nil)
	state.Seq, state.Raw, state.Ordinal = journal.Seq, journal.Raw, journal.Ordinal
	authority := publication.New(kv, "news-reset-"+journal.ID, time.Second, 1<<20)
	var revision uint64
	if entry, err := kv.Get(ctx, publication.RootKey); err == nil {
		revision = entry.Revision()
	} else if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	if err := authority.Initialize(ctx, state, revision, nil); err != nil {
		return err
	}
	snapshot, err := live.MarshalSnapshot(state.Snapshot())
	if err != nil {
		return err
	}
	liveKV, err := b.KV(ctx, bus.KVBucketLiveState)
	if err != nil {
		return err
	}
	if _, err := liveKV.Put(ctx, bus.KVLiveStateSnapshotKey, snapshot); err != nil {
		return err
	}
	floor := maintenance.Floor{Version: maintenance.ControlVersion, Initialized: true, MinimumResumeSeq: journal.Seq, BootstrapStreamSeq: journal.Raw, RunID: journal.ID, RequestID: journal.ID, WireTombstone: true, ActivatedAt: journal.Cutoff}
	if _, revision, err := maintenance.ReadControl(ctx, kv); err != nil {
		return err
	} else if revision == 0 {
		if err := maintenance.UpdateControl(ctx, kv, maintenance.Control{Version: maintenance.ControlVersion, Phase: maintenance.PhaseIdle, UpdatedAt: journal.Cutoff}); err != nil {
			return err
		}
	}
	if err := maintenance.UpdateFloor(ctx, kv, floor); err != nil {
		return err
	}
	if err := authority.Release(ctx); err != nil {
		return err
	}
	journal.State, journal.Error = "done", ""
	return save(ctx, b, journal)
}

func purgeKeys(ctx context.Context, kv jetstream.KeyValue, remove func(string) bool) error {
	keys, err := kv.Keys(ctx)
	if errors.Is(err, jetstream.ErrNoKeysFound) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, key := range keys {
		if remove(key) {
			if err := kv.Purge(ctx, key); err != nil {
				return err
			}
		}
	}
	return nil
}
