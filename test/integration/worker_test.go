package integration_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"
	goredis "github.com/redis/go-redis/v9"

	"github.com/scyther-cutter/scyther-worker/internal/adapters/amqp"
	"github.com/scyther-cutter/scyther-worker/internal/adapters/ffmpeg"
	"github.com/scyther-cutter/scyther-worker/internal/adapters/redis"
	"github.com/scyther-cutter/scyther-worker/internal/adapters/s3"
	"github.com/scyther-cutter/scyther-worker/internal/app"
	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
	"github.com/scyther-cutter/scyther-worker/internal/ports"
	"github.com/scyther-cutter/scyther-worker/internal/testutil"
)

const (
	exchange    = testutil.Exchange
	queue       = testutil.Queue
	traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
)

type env struct {
	conn    *amqp091.Connection
	storage *s3.Storage
	events  <-chan amqp091.Delivery
	flaky   *flakyExtractor
}

func TestWorkerEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test: run without -short")
	}
	e := setup(t)

	t.Run("a valid video becomes a zip and evt.video.completed", func(t *testing.T) {
		videoID, userID := uuid.NewString(), uuid.NewString()
		putSource(t, e, userID, videoID, "../testdata/sample.mp4")
		publishCommand(t, e, userID, videoID)

		assertEventType(t, waitEvent(t, e, videoID), messaging.TypeProcessingStarted)
		done := waitEvent(t, e, videoID)
		assertEventType(t, done, messaging.TypeCompleted)

		var payload struct {
			FrameCount int    `json:"frameCount"`
			ZipKey     string `json:"zipKey"`
		}
		decodePayload(t, done, &payload)
		if payload.FrameCount != 3 {
			t.Errorf("frameCount = %d, want 3 (3 s at 1 fps)", payload.FrameCount)
		}
		assertZipHasFrames(t, e, payload.ZipKey, 3)
	})

	t.Run("a file that is not a video becomes INVALID_MEDIA", func(t *testing.T) {
		videoID, userID := uuid.NewString(), uuid.NewString()
		putSource(t, e, userID, videoID, "../testdata/not-a-video.mp4")
		publishCommand(t, e, userID, videoID)

		waitEvent(t, e, videoID)
		failed := waitEvent(t, e, videoID)
		assertFailedCode(t, failed, "INVALID_MEDIA")
	})

	t.Run("a missing source becomes SOURCE_NOT_FOUND", func(t *testing.T) {
		videoID, userID := uuid.NewString(), uuid.NewString()
		publishCommand(t, e, userID, videoID)

		waitEvent(t, e, videoID)
		failed := waitEvent(t, e, videoID)
		assertFailedCode(t, failed, "SOURCE_NOT_FOUND")
	})

	t.Run("a recoverable failure comes back through the 5s queue and completes on attempt 2", func(t *testing.T) {
		videoID, userID := uuid.NewString(), uuid.NewString()
		putSource(t, e, userID, videoID, "../testdata/sample.mp4")
		e.flaky.failNext.Store(true)
		publishCommand(t, e, userID, videoID)

		started1 := waitEvent(t, e, videoID)
		started2 := waitEvent(t, e, videoID)
		done := waitEvent(t, e, videoID)

		assertEventType(t, started1, messaging.TypeProcessingStarted)
		assertEventType(t, started2, messaging.TypeProcessingStarted)
		assertEventType(t, done, messaging.TypeCompleted)
		if attempt := envelopeOf(t, done).Attempt; attempt != 2 {
			t.Fatalf("attempt = %d, want 2", attempt)
		}
	})
}

func setup(t *testing.T) *env {
	t.Helper()
	ctx := context.Background()

	conn := testutil.Dial(t, testutil.StartRabbit(t))
	events := testutil.ObserveEvents(t, conn)

	redisOpts, _ := goredis.ParseURL(testutil.StartRedis(t))
	redisClient := goredis.NewClient(redisOpts)

	storage, err := s3.New(ctx, testutil.StartS3(t))
	if err != nil {
		t.Fatal(err)
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	factory := messaging.Factory{NewID: uuid.NewString, Now: time.Now}
	publisher, consumer, err := amqp.Open(conn, exchange,
		amqp.ConsumerConfig{Queue: queue, Concurrency: 2, ShutdownTimeout: 10 * time.Second}, factory, log)
	if err != nil {
		t.Fatal(err)
	}
	flaky := &flakyExtractor{FrameExtractor: ffmpeg.NewExtractor(1)}
	uc := app.NewProcessVideo(app.Deps{
		Storage:   storage,
		Publisher: publisher,
		Progress:  redis.NewProgressSink(redisClient, time.Hour),
		Probe:     ffmpeg.NewProbe(),
		Extractor: flaky,
		Limits:    domain.Limits{MaxSizeBytes: 100 << 20, MaxDuration: time.Minute},
		WorkDir:   t.TempDir(),
		Events:    factory,
		Logger:    log,
	})

	runCtx, cancel := context.WithCancel(ctx)
	stopped := make(chan error, 1)
	go func() { stopped <- consumer.Run(runCtx, uc) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("consumer.Run: %v", err)
		}
	})

	return &env{conn: conn, storage: storage, events: events, flaky: flaky}
}

type flakyExtractor struct {
	ports.FrameExtractor
	failNext atomic.Bool
}

func (f *flakyExtractor) Extract(ctx context.Context, src string, fps float64, format domain.FrameFormat, outDir string, onProgress func(time.Duration)) error {
	if f.failNext.CompareAndSwap(true, false) {
		return errors.New("simulated ffmpeg failure")
	}
	return f.FrameExtractor.Extract(ctx, src, fps, format, outDir, onProgress)
}

func sourceKey(userID, videoID string) string {
	return fmt.Sprintf("uploads/%s/%s/source", userID, videoID)
}

func putSource(t *testing.T, e *env, userID, videoID, path string) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := e.storage.Put(context.Background(), sourceKey(userID, videoID), f); err != nil {
		t.Fatal(err)
	}
}

func publishCommand(t *testing.T, e *env, userID, videoID string) {
	t.Helper()
	body := testutil.ReadExample(t, "cmd.video.process.json")
	example := "3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01"
	exampleUser := "7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
	s := strings.ReplaceAll(string(body), example, videoID)
	s = strings.ReplaceAll(s, exampleUser, userID)
	s = strings.Replace(s, "c0a8012e-5f3b-4e2a-9d1c-6b7a8e9f0a1b", uuid.NewString(), 1)

	testutil.PublishCommand(t, e.conn, []byte(s), amqp091.Table{"traceparent": traceparent})
}

func traceID(traceparent string) string {
	if parts := strings.Split(traceparent, "-"); len(parts) == 4 {
		return parts[1]
	}
	return ""
}

func waitEvent(t *testing.T, e *env, videoID string) amqp091.Delivery {
	t.Helper()
	timeout := time.After(60 * time.Second)
	for {
		select {
		case d := <-e.events:
			if d.CorrelationId != videoID {
				continue
			}
			testutil.AssertMatchesSchema(t, d.Type+".v1", d.Body)
			if got, _ := d.Headers["traceparent"].(string); traceID(got) != traceID(traceparent) {
				t.Errorf("the event must continue the command trace: %q", got)
			}
			return d
		case <-timeout:
			t.Fatalf("no event for %s within 60 s", videoID)
		}
	}
}

func envelopeOf(t *testing.T, d amqp091.Delivery) messaging.Envelope {
	t.Helper()
	var env messaging.Envelope
	if err := json.Unmarshal(d.Body, &env); err != nil {
		t.Fatal(err)
	}
	return env
}

func decodePayload(t *testing.T, d amqp091.Delivery, v any) {
	t.Helper()
	var raw struct {
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(d.Body, &raw); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw.Payload, v); err != nil {
		t.Fatal(err)
	}
}

func assertEventType(t *testing.T, d amqp091.Delivery, want string) {
	t.Helper()
	if d.Type != want {
		t.Fatalf("event = %s, want %s: %s", d.Type, want, d.Body)
	}
}

func assertFailedCode(t *testing.T, d amqp091.Delivery, code string) {
	t.Helper()
	assertEventType(t, d, messaging.TypeFailed)
	var p struct {
		ErrorCode string `json:"errorCode"`
	}
	decodePayload(t, d, &p)
	if p.ErrorCode != code {
		t.Fatalf("errorCode = %s, want %s", p.ErrorCode, code)
	}
}

func assertZipHasFrames(t *testing.T, e *env, key string, want int) {
	t.Helper()
	dst := t.TempDir() + "/frames.zip"
	if err := e.storage.Download(context.Background(), key, dst); err != nil {
		t.Fatal(err)
	}
	f, _ := os.Open(dst)
	defer f.Close()
	b, _ := io.ReadAll(f)
	zr, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatalf("invalid zip: %v", err)
	}
	if len(zr.File) != want {
		t.Fatalf("zip with %d frames, want %d", len(zr.File), want)
	}
}
