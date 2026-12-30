package amqp

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/scyther-cutter/scyther-worker/internal/app"
	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
	"github.com/scyther-cutter/scyther-worker/internal/testutil"
)

var quietLog = slog.New(slog.NewTextHandler(io.Discard, nil))

func testFactory() messaging.Factory {
	return messaging.Factory{NewID: func() string { return "1d2e3f4a-5b6c-4d7e-8f9a-0b1c2d3e4f5a" }, Now: time.Now}
}

type failingOpener struct {
	conn   *amqp.Connection
	calls  int
	failOn int
}

func (o *failingOpener) Channel() (*amqp.Channel, error) {
	o.calls++
	if o.calls >= o.failOn {
		return nil, errors.New("no channels available")
	}
	return o.conn.Channel()
}

type closedChannelOpener struct{ conn *amqp.Connection }

func (o closedChannelOpener) Channel() (*amqp.Channel, error) {
	ch, err := o.conn.Channel()
	if err != nil {
		return nil, err
	}
	_ = ch.Close()
	return ch, nil
}

type handlerFunc func(ctx context.Context, cmd domain.ProcessCommand) (app.Outcome, error)

func (f handlerFunc) Execute(ctx context.Context, cmd domain.ProcessCommand) (app.Outcome, error) {
	return f(ctx, cmd)
}

func TestBrokerIntegration(t *testing.T) {
	url := testutil.StartRabbit(t)
	conn := testutil.Dial(t, url)
	ctx := context.Background()
	cfg := ConsumerConfig{Queue: testutil.Queue, Concurrency: 2, ShutdownTimeout: 5 * time.Second}

	t.Run("Publish waits for the confirm and follows the contract", func(t *testing.T) {
		publisher, err := NewPublisher(conn, testutil.Exchange)
		if err != nil {
			t.Fatal(err)
		}
		events := testutil.ObserveEvents(t, conn)

		cmd, _ := messaging.DecodeCommand(testutil.ReadExample(t, "cmd.video.process.json"))
		env := testFactory().ProcessingStarted(cmd)
		if err := publisher.Publish(WithTraceparent(ctx, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"), env.Type, env); err != nil {
			t.Fatalf("Publish: %v", err)
		}

		d := <-events
		testutil.AssertMatchesSchema(t, "evt.video.processing-started.v1", d.Body)
		if d.ContentType != "application/json" || d.DeliveryMode != amqp.Persistent || d.MessageId != env.MessageID ||
			d.Type != env.Type || d.CorrelationId != cmd.VideoID || d.Headers["traceparent"] != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
			t.Fatalf("AMQP properties outside the contract: %+v", d)
		}
	})

	t.Run("PublishRaw fails when the broker refuses", func(t *testing.T) {
		publisher, _ := NewPublisher(conn, testutil.Exchange)
		ch, _ := conn.Channel()
		defer ch.Close()
		_, err := ch.QueueDeclare("cheia", false, true, false, false, amqp.Table{"x-max-length": 0, "x-overflow": "reject-publish"})
		if err != nil {
			t.Fatal(err)
		}
		if err := publisher.PublishRaw(ctx, "", "cheia", amqp.Publishing{Body: []byte("x")}); err == nil {
			t.Fatal("expected an error on broker nack")
		}
	})

	t.Run("PublishRaw fails with the channel closed", func(t *testing.T) {
		publisher, _ := NewPublisher(conn, testutil.Exchange)
		if err := publisher.Close(); err != nil {
			t.Fatal(err)
		}
		if err := publisher.PublishRaw(ctx, "", testutil.Queue, amqp.Publishing{}); err == nil {
			t.Fatal("expected an error with the channel closed")
		}
	})

	t.Run("constructors propagate channel failures", func(t *testing.T) {
		if _, err := NewPublisher(&failingOpener{conn: conn, failOn: 1}, testutil.Exchange); err == nil {
			t.Error("NewPublisher: expected an error opening the channel")
		}
		if _, err := NewPublisher(closedChannelOpener{conn}, testutil.Exchange); err == nil {
			t.Error("NewPublisher: expected an error on Confirm")
		}
		if _, err := NewConsumer(&failingOpener{conn: conn, failOn: 1}, cfg, nil, testFactory(), quietLog); err == nil {
			t.Error("NewConsumer: expected an error opening the channel")
		}
		if _, err := NewConsumer(closedChannelOpener{conn}, cfg, nil, testFactory(), quietLog); err == nil {
			t.Error("NewConsumer: expected an error on Qos")
		}
		for failOn := 1; failOn <= 2; failOn++ {
			if _, _, err := Open(&failingOpener{conn: conn, failOn: failOn}, testutil.Exchange, cfg, testFactory(), quietLog); err == nil {
				t.Errorf("Open: expected an error when channel %d fails", failOn)
			}
		}
	})

	t.Run("Run fails if the queue does not exist", func(t *testing.T) {
		_, consumer, err := Open(conn, testutil.Exchange, ConsumerConfig{Queue: "does-not-exist", Concurrency: 1}, testFactory(), quietLog)
		if err != nil {
			t.Fatal(err)
		}
		if err := consumer.Run(ctx, nil); err == nil {
			t.Fatal("expected an error consuming a missing queue")
		}
	})

	t.Run("Run processes and shuts down gracefully", func(t *testing.T) {
		_, consumer, err := Open(testutil.Dial(t, url), testutil.Exchange, cfg, testFactory(), quietLog)
		if err != nil {
			t.Fatal(err)
		}
		processed := make(chan string, 1)
		handler := handlerFunc(func(_ context.Context, cmd domain.ProcessCommand) (app.Outcome, error) {
			processed <- cmd.VideoID
			return app.OutcomeCompleted, nil
		})

		runCtx, stop := context.WithCancel(ctx)
		result := runInBackground(consumer, runCtx, handler)
		waitUntil(t, consumer.Consuming)

		testutil.PublishCommand(t, conn, testutil.ReadExample(t, "cmd.video.process.json"), nil)
		if got := <-processed; got != "3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01" {
			t.Fatalf("processed %s", got)
		}

		stop()
		if err := <-result; err != nil {
			t.Fatalf("Run: %v", err)
		}
		if consumer.Consuming() {
			t.Fatal("after stopping, Consuming must be false")
		}
		ch, _ := conn.Channel()
		defer ch.Close()
		if _, ok, _ := ch.Get(testutil.Queue, false); ok {
			t.Fatal("the queue should be empty after the ack")
		}
	})

	t.Run("an expired shutdown deadline cancels the job and requeues the message", func(t *testing.T) {
		quick := cfg
		quick.ShutdownTimeout = 100 * time.Millisecond
		_, consumer, err := Open(testutil.Dial(t, url), testutil.Exchange, quick, testFactory(), quietLog)
		if err != nil {
			t.Fatal(err)
		}
		started := make(chan struct{})
		handler := handlerFunc(func(jobCtx context.Context, _ domain.ProcessCommand) (app.Outcome, error) {
			close(started)
			<-jobCtx.Done()
			return 0, jobCtx.Err()
		})

		runCtx, stop := context.WithCancel(ctx)
		result := runInBackground(consumer, runCtx, handler)
		waitUntil(t, consumer.Consuming)
		testutil.PublishCommand(t, conn, testutil.ReadExample(t, "cmd.video.process.json"), nil)
		<-started

		stop()
		if err := <-result; err != nil {
			t.Fatalf("Run: %v", err)
		}

		ch, _ := conn.Channel()
		defer ch.Close()
		d, ok, err := ch.Get(testutil.Queue, true)
		if err != nil || !ok || !d.Redelivered {
			t.Fatalf("expected the message back in the queue (ok=%v, err=%v)", ok, err)
		}
	})

	t.Run("Run returns an error if the connection drops", func(t *testing.T) {
		ownConn := testutil.Dial(t, url)
		_, consumer, err := Open(ownConn, testutil.Exchange, cfg, testFactory(), quietLog)
		if err != nil {
			t.Fatal(err)
		}
		result := runInBackground(consumer, ctx, nil)
		waitUntil(t, consumer.Consuming)

		_ = ownConn.Close()
		if err := <-result; err == nil || !strings.Contains(err.Error(), "closed") {
			t.Fatalf("expected a closed channel error, got %v", err)
		}
	})
}

func runInBackground(c *Consumer, ctx context.Context, h Handler) <-chan error {
	result := make(chan error, 1)
	go func() { result <- c.Run(ctx, h) }()
	return result
}

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 10 s")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
