package amqp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/propagation"

	"github.com/scyther-cutter/scyther-worker/internal/messaging"
)

type channelOpener interface {
	Channel() (*amqp.Channel, error)
}

func Open(conn channelOpener, exchange string, cfg ConsumerConfig, events messaging.Factory, log *slog.Logger) (*Publisher, *Consumer, error) {
	publisher, err := NewPublisher(conn, exchange)
	if err != nil {
		return nil, nil, err
	}
	consumer, err := NewConsumer(conn, cfg, publisher, events, log)
	if err != nil {
		return nil, nil, err
	}
	return publisher, consumer, nil
}

type Publisher struct {
	ch       *amqp.Channel
	exchange string
	mu       sync.Mutex
}

func NewPublisher(conn channelOpener, exchange string) (*Publisher, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("opening the publish channel: %w", err)
	}
	if err := ch.Confirm(false); err != nil {
		return nil, fmt.Errorf("enabling publisher confirms: %w", err)
	}
	return &Publisher{ch: ch, exchange: exchange}, nil
}

func (p *Publisher) Publish(ctx context.Context, routingKey string, env messaging.Envelope) error {
	return p.PublishRaw(ctx, p.exchange, routingKey, publishing(ctx, env.Type, env.MessageID, env.CorrelationID, env.JSON()))
}

func (p *Publisher) PublishRaw(ctx context.Context, exchange, key string, msg amqp.Publishing) error {
	p.mu.Lock()
	confirm, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, exchange, key, false, false, msg)
	p.mu.Unlock()
	if err != nil {
		return fmt.Errorf("publishing %s: %w", key, err)
	}

	if !confirm.Wait() {
		return errors.New("broker did not confirm the message " + key)
	}
	return nil
}

func (p *Publisher) Close() error { return p.ch.Close() }

func publishing(ctx context.Context, typ, messageID, correlationID string, body []byte) amqp.Publishing {
	return amqp.Publishing{
		ContentType:   "application/json",
		DeliveryMode:  amqp.Persistent,
		MessageId:     messageID,
		Type:          typ,
		CorrelationId: correlationID,
		Timestamp:     time.Now(),
		Headers:       amqp.Table{"traceparent": Traceparent(ctx)},
		Body:          body,
	}
}

const tracerName = "github.com/scyther-cutter/scyther-worker"

type headerCarrier amqp.Table

func (h headerCarrier) Get(key string) string {
	v, _ := h[key].(string)
	return v
}

func (h headerCarrier) Set(key, value string) { h[key] = value }

func (h headerCarrier) Keys() []string {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	return keys
}

func WithTraceparent(ctx context.Context, tp string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, headerCarrier{"traceparent": tp})
}

// Without a valid span (tracing off and no incoming traceparent) it generates one, so the API and
// notification always get the header the contract promises.
func Traceparent(ctx context.Context) string {
	carrier := headerCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	if tp := carrier.Get("traceparent"); tp != "" {
		return tp
	}
	traceID := make([]byte, 16)
	spanID := make([]byte, 8)
	_, _ = rand.Read(traceID)
	_, _ = rand.Read(spanID)
	return "00-" + hex.EncodeToString(traceID) + "-" + hex.EncodeToString(spanID) + "-01"
}
