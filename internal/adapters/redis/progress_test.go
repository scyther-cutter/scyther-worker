package redis_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/scyther-cutter/scyther-worker/internal/adapters/redis"
	"github.com/scyther-cutter/scyther-worker/internal/testutil"
)

const videoID = "3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01"

func startRedis(t *testing.T) *goredis.Client {
	t.Helper()
	opts, err := goredis.ParseURL(testutil.StartRedis(t))
	if err != nil {
		t.Fatal(err)
	}
	client := goredis.NewClient(opts)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestReportPublishesAndStoresLastValue(t *testing.T) {
	client := startRedis(t)
	ctx := context.Background()

	sub := client.Subscribe(ctx, "video:"+videoID+":progress")
	defer sub.Close()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	sink := redis.NewProgressSink(client, time.Hour)
	sink.Now = func() time.Time { return now }

	mustReport(t, sink, 10)
	mustReport(t, sink, 20)
	now = now.Add(time.Second)
	mustReport(t, sink, 30)
	mustReport(t, sink, 100)

	var got []int
	for range 3 {
		msg, err := sub.ReceiveMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		testutil.AssertMatchesSchema(t, "progress.v1", []byte(msg.Payload))
		got = append(got, percentOf(t, msg.Payload))
	}
	if got[0] != 10 || got[1] != 30 || got[2] != 100 {
		t.Fatalf("published %v, want [10 30 100]", got)
	}

	last, err := client.Get(ctx, "video:"+videoID+":progress").Result()
	if err != nil || percentOf(t, last) != 100 {
		t.Fatalf("last value = %q (%v), want percent 100", last, err)
	}
	if ttl := client.TTL(ctx, "video:"+videoID+":progress").Val(); ttl <= 0 || ttl > time.Hour {
		t.Fatalf("TTL = %v, want between 0 and 1h", ttl)
	}
}

func mustReport(t *testing.T, sink *redis.ProgressSink, pct int) {
	t.Helper()
	if err := sink.Report(context.Background(), videoID, pct); err != nil {
		t.Fatalf("Report(%d): %v", pct, err)
	}
}

func percentOf(t *testing.T, payload string) int {
	t.Helper()
	var p struct {
		Percent int `json:"percent"`
	}
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		t.Fatal(err)
	}
	return p.Percent
}
