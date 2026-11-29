package newsreset

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/ankojh/dor/internal/bus"
	"github.com/ankojh/dor/internal/live"
	"github.com/ankojh/dor/internal/maintenance"
	"github.com/ankojh/dor/internal/pb/dorv1"
	"github.com/ankojh/dor/internal/publication"
	"google.golang.org/protobuf/proto"
)

func resetTestBus(t *testing.T) (*bus.Bus, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	b, err := bus.Connect(ctx, bus.Options{
		ListenAddr: "127.0.0.1:0",
		StoreDir:   filepath.Join(t.TempDir(), "nats"),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("connect isolated embedded bus: %v", err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("close isolated embedded bus: %v", err)
		}
	})
	return b, ctx
}

func TestRequestIsIdempotentAndRefusesActiveMaintenance(t *testing.T) {
	b, ctx := resetTestBus(t)
	first, err := Request(ctx, b)
	if err != nil {
		t.Fatalf("first Request: %v", err)
	}
	second, err := Request(ctx, b)
	if err != nil {
		t.Fatalf("duplicate Request: %v", err)
	}
	if first.ID == "" || first.State != "pending" || second.ID != first.ID {
		t.Fatalf("first=%+v duplicate=%+v, want same pending journal", first, second)
	}

	kv, err := b.KV(ctx, bus.KVBucketPublisher)
	if err != nil {
		t.Fatal(err)
	}
	if err := maintenance.UpdateControl(ctx, kv, maintenance.Control{
		Version:  maintenance.ControlVersion,
		Phase:    maintenance.PhaseDraining,
		Required: true,
	}); err != nil {
		t.Fatalf("write active maintenance control: %v", err)
	}
	if _, err := Request(ctx, b); err == nil || !strings.Contains(err.Error(), "active maintenance") {
		t.Fatalf("Request during active maintenance error = %v", err)
	}
}

func TestResumePurgesNewsAndBuildsMonotonicEmptyBaseline(t *testing.T) {
	b, ctx := resetTestBus(t)
	seedResetState(t, b, ctx)
	journal, err := Request(ctx, b)
	if err != nil {
		t.Fatalf("Request: %v", err)
	}

	clearCalls := 0
	if err := Resume(ctx, b, func(context.Context) error {
		clearCalls++
		return nil
	}); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if clearCalls != 1 {
		t.Fatalf("clear callback calls = %d, want 1", clearCalls)
	}

	gotJournal, err := Read(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if gotJournal.ID != journal.ID || gotJournal.State != "done" || !gotJournal.Baseline {
		t.Fatalf("completed journal = %+v", gotJournal)
	}
	if gotJournal.Seq != 56 || gotJournal.Raw != 60 || gotJournal.Ordinal != 10 {
		t.Fatalf("baseline watermarks = (%d,%d,%d), want (56,60,10)", gotJournal.Seq, gotJournal.Raw, gotJournal.Ordinal)
	}

	kv, _ := b.KV(ctx, bus.KVBucketPublisher)
	rootEntry, err := kv.Get(ctx, publication.RootKey)
	if err != nil {
		t.Fatalf("read publication root: %v", err)
	}
	root, err := publication.DecodeRoot(rootEntry.Value())
	if err != nil {
		t.Fatalf("decode publication root: %v", err)
	}
	if root.Seq != 56 || root.Raw != 60 || root.Head != 10 || len(root.Entries) != 0 {
		t.Fatalf("empty root = %+v", root)
	}
	loaded, pending, err := publication.New(kv, "reset-test-reader", time.Second, 1<<20).Load(ctx)
	if err != nil {
		t.Fatalf("load empty publication state: %v", err)
	}
	if pending != nil || loaded.Seq != 56 || loaded.Raw != 60 || loaded.Ordinal != 10 ||
		len(loaded.Stories) != 0 || len(loaded.Links) != 0 || len(loaded.Rows) != 0 {
		t.Fatalf("loaded reset state=%+v pending=%+v", loaded, pending)
	}

	liveKV, _ := b.KV(ctx, bus.KVBucketLiveState)
	snapshotEntry, err := liveKV.Get(ctx, bus.KVLiveStateSnapshotKey)
	if err != nil {
		t.Fatalf("read empty live snapshot: %v", err)
	}
	var snapshot dorv1.Snapshot
	if err := live.UnmarshalSnapshot(snapshotEntry.Value(), &snapshot); err != nil {
		t.Fatalf("decode empty live snapshot: %v", err)
	}
	if snapshot.Seq != 56 || len(snapshot.Stories) != 0 || len(snapshot.Links) != 0 || len(snapshot.RecentWire) != 0 {
		t.Fatalf("reset live snapshot = %+v", &snapshot)
	}

	floor, _, err := maintenance.ReadFloor(ctx, kv)
	if err != nil {
		t.Fatal(err)
	}
	if !floor.Valid() || floor.MinimumResumeSeq != 56 || floor.BootstrapStreamSeq != 60 ||
		floor.RunID != journal.ID || floor.RequestID != journal.ID {
		t.Fatalf("reset floor = %+v", floor)
	}

	for _, name := range bus.StreamOrder() {
		stream, err := b.StreamNamed(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		info, err := stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.State.Msgs != 0 {
			t.Errorf("stream %s retained %d messages after reset", name, info.State.Msgs)
		}
	}

	for _, bucketName := range []string{bus.KVBucketSeen, bus.KVBucketSourceHealth, bus.KVBucketSession, bus.KVBucketBudgets, bus.KVBucketSpend} {
		bucket, err := b.KV(ctx, bucketName)
		if err != nil {
			t.Fatal(err)
		}
		if entry, err := bucket.Get(ctx, "keep.me"); err != nil || string(entry.Value()) != bucketName {
			t.Errorf("preserved bucket %s key = %v, error = %v", bucketName, entry, err)
		}
	}
	for _, bucketName := range []string{bus.KVBucketJoins, bus.KVBucketAlertDelivery, bus.KVBucketEvalPending} {
		bucket, err := b.KV(ctx, bucketName)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bucket.Get(ctx, "remove.me"); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Errorf("purged bucket %s retained key; error = %v", bucketName, err)
		}
	}
	for _, key := range []string{"v2.old", "chunk.old", "stage.old"} {
		if _, err := kv.Get(ctx, key); !errors.Is(err, jetstream.ErrKeyNotFound) {
			t.Errorf("publisher key %s survived reset; error = %v", key, err)
		}
	}
	if _, err := kv.Get(ctx, "ops.keep"); err != nil {
		t.Errorf("unrelated publisher key was purged: %v", err)
	}
}

func TestResumeBaselineIncludesPublishedPendingPublication(t *testing.T) {
	b, ctx := resetTestBus(t)
	kv, err := b.KV(ctx, bus.KVBucketPublisher)
	if err != nil {
		t.Fatal(err)
	}
	store := publication.New(kv, "before-reset-pending", time.Second, 1<<20)
	if err := store.Initialize(ctx, publication.NewState(nil), 0, nil); err != nil {
		t.Fatalf("initialize publication state: %v", err)
	}

	// Build a consistent committed root and DELTA stream before reserving a
	// multi-delta batch. The final reservation is published but not committed,
	// matching a crash after JetStream accepted the outbox payload.
	committed := []struct {
		ordinal, previousSeq, previousRaw uint64
		deltas                            []*dorv1.Delta
	}{
		{1, 0, 0, []*dorv1.Delta{{Seq: 1, Body: &dorv1.Delta_StoryExpire{StoryExpire: "old-a"}}, {Seq: 2, Body: &dorv1.Delta_StoryExpire{StoryExpire: "old-b"}}}},
		{2, 2, 1, []*dorv1.Delta{{Seq: 3, Body: &dorv1.Delta_StoryExpire{StoryExpire: "old-c"}}}},
	}
	for _, item := range committed {
		data, err := proto.Marshal(&dorv1.DeltaBatch{Deltas: item.deltas})
		if err != nil {
			t.Fatal(err)
		}
		record := &publication.Record{Ordinal: item.ordinal, PreviousSeq: item.previousSeq, PreviousRaw: item.previousRaw, Data: data}
		if err := store.Reserve(ctx, record); err != nil {
			t.Fatalf("reserve committed record %d: %v", item.ordinal, err)
		}
		if _, err := b.Publish(ctx, bus.SubjectDeltaOut, data); err != nil {
			t.Fatalf("publish committed record %d: %v", item.ordinal, err)
		}
		seq, raw, err := record.End()
		if err != nil {
			t.Fatalf("record %d End: %v", item.ordinal, err)
		}
		if err := store.Commit(ctx, item.ordinal, seq, raw); err != nil {
			t.Fatalf("commit record %d: %v", item.ordinal, err)
		}
	}

	pendingData, err := proto.Marshal(&dorv1.DeltaBatch{Deltas: []*dorv1.Delta{
		{Seq: 4, Body: &dorv1.Delta_StoryExpire{StoryExpire: "pending-a"}},
		{Seq: 5, Body: &dorv1.Delta_StoryExpire{StoryExpire: "pending-b"}},
		{Seq: 6, Body: &dorv1.Delta_StoryExpire{StoryExpire: "pending-c"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	pending := &publication.Record{Ordinal: 3, PreviousSeq: 3, PreviousRaw: 2, Data: pendingData}
	if err := store.Reserve(ctx, pending); err != nil {
		t.Fatalf("reserve pending record: %v", err)
	}
	if _, err := b.Publish(ctx, bus.SubjectDeltaOut, pendingData); err != nil {
		t.Fatalf("publish pending record: %v", err)
	}
	pendingEnd, _, err := pending.End()
	if err != nil {
		t.Fatalf("pending record End: %v", err)
	}
	stream, err := b.JS().Stream(ctx, bus.StreamDelta)
	if err != nil {
		t.Fatal(err)
	}
	streamInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deltaTail := streamInfo.State.LastSeq
	if pending.Ordinal != 3 || pendingEnd != 6 || deltaTail != 3 {
		t.Fatalf("unexpected pending fixture ordinal=%d end=%d DELTA tail=%d", pending.Ordinal, pendingEnd, deltaTail)
	}

	if _, err := Request(ctx, b); err != nil {
		t.Fatalf("Request: %v", err)
	}
	if err := Resume(ctx, b, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	got, err := Read(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if got.Seq <= pendingEnd || got.Seq <= deltaTail {
		t.Errorf("reset baseline Seq=%d must exceed pending End=%d and delivered DELTA tail=%d", got.Seq, pendingEnd, deltaTail)
	}
	if got.Raw != deltaTail {
		t.Errorf("reset baseline Raw=%d, want actual DELTA stream tail %d", got.Raw, deltaTail)
	}
	if got.Ordinal <= pending.Ordinal {
		t.Errorf("reset baseline Ordinal=%d must exceed pending ordinal %d", got.Ordinal, pending.Ordinal)
	}
}

func TestResumeFailureIsJournaledAndPendingBaselineCanBeRetried(t *testing.T) {
	b, ctx := resetTestBus(t)
	seedResetState(t, b, ctx)
	requested, err := Request(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	clearFailure := errors.New("scratch SQL clear failed")
	if err := Resume(ctx, b, func(context.Context) error { return clearFailure }); !errors.Is(err, clearFailure) {
		t.Fatalf("first Resume error = %v, want clear failure", err)
	}
	failed, err := Read(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if failed.ID != requested.ID || failed.State != "failed" || !failed.Baseline || failed.Error == "" {
		t.Fatalf("failed journal = %+v", failed)
	}
	watermarks := [3]uint64{failed.Seq, failed.Raw, failed.Ordinal}

	clearCalls := 0
	resume := func() error {
		return Resume(ctx, b, func(context.Context) error {
			clearCalls++
			return nil
		})
	}
	if err := resume(); err != nil {
		t.Fatalf("retry Resume: %v", err)
	}
	done, err := Read(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if done.State != "done" || [3]uint64{done.Seq, done.Raw, done.Ordinal} != watermarks || clearCalls != 1 {
		t.Fatalf("retry journal=%+v clear calls=%d, want done with unchanged baseline %v", done, clearCalls, watermarks)
	}
	if err := resume(); err != nil {
		t.Fatalf("Resume after done should be a no-op: %v", err)
	}
	if clearCalls != 1 {
		t.Fatalf("clear callback called %d times after completion, want 1", clearCalls)
	}
}

func TestRequestAndResumeRejectExternalNATSMode(t *testing.T) {
	server, err := natsserver.NewServer(&natsserver.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		JetStream: true,
		StoreDir:  filepath.Join(t.TempDir(), "nats"),
	})
	if err != nil {
		t.Fatalf("new scratch NATS server: %v", err)
	}
	server.Start()
	t.Cleanup(func() { server.Shutdown(); server.WaitForShutdown() })
	if !server.ReadyForConnections(10 * time.Second) {
		t.Fatal("scratch NATS server did not become ready")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	b, err := bus.Connect(ctx, bus.Options{URL: server.ClientURL(), Provision: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatalf("connect external-mode test client: %v", err)
	}
	defer b.Close()
	if b.Embedded() {
		t.Fatal("external-mode client unexpectedly owns its NATS server")
	}
	if _, err := Request(ctx, b); err == nil || !strings.Contains(err.Error(), "single process") {
		t.Fatalf("Request external-mode error = %v", err)
	}
	kv, err := b.KV(ctx, bus.KVBucketPublisher)
	if err != nil {
		t.Fatal(err)
	}
	pending, _ := json.Marshal(Journal{ID: "external-reset", Cutoff: 10, State: "pending"})
	if _, err := kv.Put(ctx, Key, pending); err != nil {
		t.Fatal(err)
	}
	clearCalls := 0
	err = Resume(ctx, b, func(context.Context) error { clearCalls++; return nil })
	if err == nil || !strings.Contains(err.Error(), "single process") || clearCalls != 0 {
		t.Fatalf("Resume external-mode error=%v clear callback calls=%d", err, clearCalls)
	}
}

func seedResetState(t *testing.T, b *bus.Bus, ctx context.Context) {
	t.Helper()
	kv, err := b.KV(ctx, bus.KVBucketPublisher)
	if err != nil {
		t.Fatal(err)
	}
	publicationStore := publication.New(kv, "before-reset", time.Second, 1<<20)
	state := publication.NewState(nil)
	state.Seq, state.Raw, state.Ordinal = 40, 60, 9
	if err := publicationStore.Initialize(ctx, state, 0, nil); err != nil {
		t.Fatalf("initialize pre-reset publication state: %v", err)
	}
	if err := maintenance.UpdateControl(ctx, kv, maintenance.Control{
		Version:   maintenance.ControlVersion,
		Phase:     maintenance.PhaseIdle,
		UpdatedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("seed idle maintenance control: %v", err)
	}
	if err := maintenance.UpdateFloor(ctx, kv, maintenance.Floor{
		Initialized: true, MinimumResumeSeq: 55, BootstrapStreamSeq: 50, WireTombstone: true,
	}); err != nil {
		t.Fatalf("seed maintenance floor: %v", err)
	}

	for _, item := range []struct{ bucket, key string }{
		{bus.KVBucketSeen, "keep.me"},
		{bus.KVBucketSourceHealth, "keep.me"},
		{bus.KVBucketSession, "keep.me"},
		{bus.KVBucketBudgets, "keep.me"},
		{bus.KVBucketSpend, "keep.me"},
		{bus.KVBucketJoins, "remove.me"},
		{bus.KVBucketAlertDelivery, "remove.me"},
		{bus.KVBucketEvalPending, "remove.me"},
	} {
		bucket, err := b.KV(ctx, item.bucket)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bucket.Put(ctx, item.key, []byte(item.bucket)); err != nil {
			t.Fatalf("seed %s/%s: %v", item.bucket, item.key, err)
		}
	}
	for key, value := range map[string]string{"v2.old": "news", "chunk.old": "news", "stage.old": "news", "ops.keep": "settings"} {
		if _, err := kv.Put(ctx, key, []byte(value)); err != nil {
			t.Fatalf("seed publisher/%s: %v", key, err)
		}
	}

	streamSubjects := map[string]string{
		bus.StreamIngest: bus.SubjectArticleRaw,
		bus.StreamEnrich: bus.SubjectArticleClean,
		bus.StreamStory:  "story.changed.reset-test",
		bus.StreamAlert:  bus.SubjectMatchAlert,
		bus.StreamDelta:  bus.SubjectDeltaOut,
		bus.StreamMatch:  "match.filter.reset-test",
		bus.StreamDLQ:    "dlq.reset-test",
		bus.StreamEcho:   "echo.reset-test",
	}
	for _, name := range bus.StreamOrder() {
		count := 1
		if name == bus.StreamDelta {
			count = 3
		}
		for i := 0; i < count; i++ {
			payload := []byte(name)
			if name == bus.StreamDelta {
				payload, err = proto.Marshal(&dorv1.DeltaBatch{Deltas: []*dorv1.Delta{{
					Seq: uint64(i + 1), Body: &dorv1.Delta_StoryExpire{StoryExpire: "reset-test"},
				}}})
				if err != nil {
					t.Fatalf("encode DELTA reset fixture %d: %v", i+1, err)
				}
			}
			if _, err := b.Publish(ctx, streamSubjects[name], payload); err != nil {
				t.Fatalf("seed stream %s: %v", name, err)
			}
		}
	}
}
