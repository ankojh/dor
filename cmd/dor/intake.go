package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/ankojh/dor/internal/bus"
	"github.com/ankojh/dor/internal/intake"
)

// intakeCommand flips the news-intake pause switch on a running stack. The
// running process re-reads the switch every few seconds. A stopped stack is
// started paused with `dor run --intake-paused` instead.
func intakeCommand(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: dor intake pause|resume|status [nats-url]")
	}
	url := envOr("DOR_NATS_URL", "nats://127.0.0.1:4222")
	if len(args) > 1 {
		url = args[1]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	nc, err := nats.Connect(url, nats.Timeout(3*time.Second))
	if err != nil {
		return fmt.Errorf("connect %s (is `make run` running?): %w", url, err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	kv, err := js.KeyValue(ctx, bus.KVBucketPublisher)
	if err != nil {
		return fmt.Errorf("publisher KV: %w", err)
	}
	switch args[0] {
	case "pause", "resume":
		paused := args[0] == "pause"
		data, _ := json.Marshal(intake.Record{Paused: paused, UpdatedAt: time.Now().Unix()})
		if _, err := kv.Put(ctx, intake.KVKey, data); err != nil {
			return err
		}
		if paused {
			fmt.Println("News intake paused: no new articles and no jev calls. Stored stories stay on the globe.")
		} else {
			fmt.Println("News intake resumed.")
		}
		return nil
	case "status":
		entry, err := kv.Get(ctx, intake.KVKey)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			fmt.Println("News intake: running (never paused)")
			return nil
		}
		if err != nil {
			return err
		}
		var rec intake.Record
		if err := json.Unmarshal(entry.Value(), &rec); err != nil {
			return err
		}
		state := "running"
		if rec.Paused {
			state = "PAUSED (no jev spend)"
		}
		fmt.Printf("News intake: %s since %s\n", state, time.Unix(rec.UpdatedAt, 0).Format(time.RFC1123))
		return nil
	default:
		fmt.Fprintln(os.Stderr, "usage: dor intake pause|resume|status [nats-url]")
		return fmt.Errorf("unknown intake action %q", args[0])
	}
}
