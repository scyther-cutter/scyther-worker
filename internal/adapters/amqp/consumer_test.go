package amqp

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/scyther-cutter/scyther-worker/internal/app"
	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
	"github.com/scyther-cutter/scyther-worker/internal/testutil"
)

type fakeAck struct{ result string }

func (a *fakeAck) Ack(uint64, bool) error { a.result = "ack"; return nil }
func (a *fakeAck) Nack(_ uint64, _ bool, requeue bool) error {
	if requeue {
		a.result = "nack-requeue"
	} else {
		a.result = "nack-dlq"
	}
	return nil
}
func (a *fakeAck) Reject(_ uint64, requeue bool) error { return a.Nack(0, false, requeue) }

type rawPublish struct {
	exchange, key string
	msg           amqp.Publishing
}

type fakeRaw struct {
	err       error
	published []rawPublish
}

func (f *fakeRaw) PublishRaw(_ context.Context, exchange, key string, msg amqp.Publishing) error {
	if f.err != nil {
		return f.err
	}
	f.published = append(f.published, rawPublish{exchange, key, msg})
	return nil
}

type fakeHandler struct {
	outcome app.Outcome
	err     error
	gotCmd  domain.ProcessCommand
	gotTP   string
}

func (h *fakeHandler) Execute(ctx context.Context, cmd domain.ProcessCommand) (app.Outcome, error) {
	h.gotCmd = cmd
	h.gotTP = Traceparent(ctx)
	return h.outcome, h.err
}

type fakeRecorder struct {
	inFlight int
	outcomes []string
}

func (r *fakeRecorder) JobStarted() { r.inFlight++ }
func (r *fakeRecorder) JobFinished(outcome string, _ time.Duration) {
	r.inFlight--
	r.outcomes = append(r.outcomes, outcome)
}

func newTestConsumer(raw *fakeRaw) *Consumer {
	return newTestConsumerWith(raw, &fakeRecorder{})
}

func newTestConsumerWith(raw *fakeRaw, rec *fakeRecorder) *Consumer {
	return &Consumer{
		metrics:   rec,
		queue:     "scyther-worker.process",
		publisher: raw,
		events:    messaging.Factory{NewID: func() string { return "1d2e3f4a-5b6c-4d7e-8f9a-0b1c2d3e4f5a" }, Now: time.Now},
		log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func delivery(t *testing.T, body []byte) (amqp.Delivery, *fakeAck) {
	ack := &fakeAck{}
	return amqp.Delivery{
		Acknowledger: ack,
		Body:         body,
		Headers:      amqp.Table{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
	}, ack
}

func commandBody(t *testing.T, attempt int) []byte {
	body := testutil.ReadExample(t, "cmd.video.process.json")
	if attempt == 1 {
		return body
	}
	cmd, err := messaging.DecodeCommand(body)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Attempt = attempt - 1
	f := messaging.Factory{NewID: func() string { return "c0a8012e-5f3b-4e2a-9d1c-6b7a8e9f0a1b" }, Now: time.Now}
	return f.NextAttempt(cmd).JSON()
}

func TestHandleRoutesByOutcome(t *testing.T) {
	cases := []struct {
		name      string
		attempt   int
		outcome   app.Outcome
		err       error
		wantAck   string
		wantQueue string
		wantLabel string
	}{
		{"completed", 1, app.OutcomeCompleted, nil, "ack", "", "completed"},
		{"permanent failure", 1, app.OutcomeFailed, nil, "ack", "", "failed"},
		{"retry after attempt 1", 1, app.OutcomeRetry, nil, "ack", "scyther-worker.process.retry.5s", "retry"},
		{"retry after attempt 2", 2, app.OutcomeRetry, nil, "ack", "scyther-worker.process.retry.30s", "retry"},
		{"exhausted", 3, app.OutcomeExhausted, nil, "ack", "scyther-worker.process.dlq", "exhausted"},
		{"retry without a wait queue", 3, app.OutcomeRetry, nil, "nack-dlq", "", "retry"},
		{"event publish fails", 1, 0, app.ErrPublish, "nack-requeue", "", "requeued"},
		{"shutdown midway", 1, 0, context.Canceled, "nack-requeue", "", "requeued"},
		{"unexpected error", 1, 0, errors.New("bug"), "nack-dlq", "", "dead_letter"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := &fakeHandler{outcome: c.outcome, err: c.err}
			raw := &fakeRaw{}
			d, ack := delivery(t, commandBody(t, c.attempt))

			rec := &fakeRecorder{}
			newTestConsumerWith(raw, rec).handle(context.Background(), h, d)

			if rec.inFlight != 0 || len(rec.outcomes) != 1 || rec.outcomes[0] != c.wantLabel {
				t.Errorf("metric = %v (in flight %d), want [%s]", rec.outcomes, rec.inFlight, c.wantLabel)
			}
			if ack.result != c.wantAck {
				t.Errorf("ack = %s, want %s", ack.result, c.wantAck)
			}
			if c.wantQueue == "" {
				if len(raw.published) != 0 {
					t.Errorf("should not republish, published %+v", raw.published)
				}
				return
			}
			if len(raw.published) != 1 {
				t.Fatalf("expected 1 republish, got %d", len(raw.published))
			}
			p := raw.published[0]
			if p.exchange != "" || p.key != c.wantQueue {
				t.Errorf("republished to %q/%q, want the default exchange and %s", p.exchange, p.key, c.wantQueue)
			}
			if p.msg.DeliveryMode != amqp.Persistent || p.msg.Headers["traceparent"] == nil {
				t.Errorf("the republish must be persistent and keep the traceparent: %+v", p.msg)
			}
		})
	}
}

func TestHandleRetryIncrementsAttempt(t *testing.T) {
	h := &fakeHandler{outcome: app.OutcomeRetry}
	raw := &fakeRaw{}
	d, _ := delivery(t, commandBody(t, 1))

	newTestConsumer(raw).handle(context.Background(), h, d)

	testutil.AssertMatchesSchema(t, "cmd.video.process.v1", raw.published[0].msg.Body)
	cmd, err := messaging.DecodeCommand(raw.published[0].msg.Body)
	if err != nil || cmd.Attempt != 2 {
		t.Fatalf("the new attempt must have attempt 2, got %d (%v)", cmd.Attempt, err)
	}
	if raw.published[0].msg.MessageId != cmd.MessageID {
		t.Errorf("the message_id property must match the envelope messageId")
	}
}

func TestHandleRetryPublishFailureRequeues(t *testing.T) {
	h := &fakeHandler{outcome: app.OutcomeRetry}
	raw := &fakeRaw{err: errors.New("broker down")}
	d, ack := delivery(t, commandBody(t, 1))

	newTestConsumer(raw).handle(context.Background(), h, d)

	if ack.result != "nack-requeue" {
		t.Fatalf("if the retry could not be scheduled, the message goes back to the queue; got %s", ack.result)
	}
}

func TestHandleInvalidMessageGoesToDLQ(t *testing.T) {
	h := &fakeHandler{}
	d, ack := delivery(t, []byte(`{"this": "is not a command"}`))
	rec := &fakeRecorder{}

	newTestConsumerWith(&fakeRaw{}, rec).handle(context.Background(), h, d)

	if len(rec.outcomes) != 1 || rec.outcomes[0] != "invalid" {
		t.Errorf("metric = %v, want [invalid]", rec.outcomes)
	}
	if ack.result != "nack-dlq" {
		t.Fatalf("an invalid message goes to the DLQ, got %s", ack.result)
	}
	if h.gotCmd.VideoID != "" {
		t.Fatal("the use case must not be called with an invalid message")
	}
}

func TestHandlePropagatesTraceparent(t *testing.T) {
	h := &fakeHandler{outcome: app.OutcomeCompleted}
	d, _ := delivery(t, commandBody(t, 1))

	newTestConsumer(&fakeRaw{}).handle(context.Background(), h, d)

	if h.gotTP != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatalf("traceparent did not reach the use case: %q", h.gotTP)
	}
}

func TestTraceparentIsGeneratedWhenMissing(t *testing.T) {
	tp := Traceparent(context.Background())
	if len(tp) != 55 || tp[:3] != "00-" {
		t.Fatalf("invalid generated traceparent: %q", tp)
	}
}

func TestRequeueAllNacksEverythingLeft(t *testing.T) {
	acks := []*fakeAck{{}, {}}
	deliveries := make(chan amqp.Delivery, len(acks))
	for _, a := range acks {
		deliveries <- amqp.Delivery{Acknowledger: a}
	}
	close(deliveries)

	requeueAll(deliveries)

	for i, a := range acks {
		if a.result != "nack-requeue" {
			t.Errorf("message %d: %s, want nack-requeue", i, a.result)
		}
	}
}

func TestHeaderCarrierListsKeys(t *testing.T) {
	c := headerCarrier{"traceparent": "x", "tracestate": "y"}
	keys := c.Keys()
	if len(keys) != 2 {
		t.Fatalf("keys = %v, want 2", keys)
	}
}
