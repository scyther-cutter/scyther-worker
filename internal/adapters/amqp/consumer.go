package amqp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/scyther-cutter/scyther-worker/internal/app"
	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
)

type Handler interface {
	Execute(ctx context.Context, cmd domain.ProcessCommand) (app.Outcome, error)
}

type rawPublisher interface {
	PublishRaw(ctx context.Context, exchange, key string, msg amqp.Publishing) error
}

var retrySuffixes = []string{".retry.5s", ".retry.30s"}

const consumerTag = "scyther-worker"

type ConsumerConfig struct {
	Queue           string
	Concurrency     int
	ShutdownTimeout time.Duration
}

type Consumer struct {
	ch              *amqp.Channel
	queue           string
	shutdownTimeout time.Duration
	publisher       rawPublisher
	events          messaging.Factory
	log             *slog.Logger
	consuming       atomic.Bool
}

func NewConsumer(conn channelOpener, cfg ConsumerConfig, publisher rawPublisher, events messaging.Factory, log *slog.Logger) (*Consumer, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("abrindo canal de consumo: %w", err)
	}
	if err := ch.Qos(cfg.Concurrency, 0, false); err != nil {
		return nil, fmt.Errorf("configurando prefetch: %w", err)
	}
	return &Consumer{
		ch:              ch,
		queue:           cfg.Queue,
		shutdownTimeout: cfg.ShutdownTimeout,
		publisher:       publisher,
		events:          events,
		log:             log,
	}, nil
}

func (c *Consumer) Consuming() bool { return c.consuming.Load() }

func (c *Consumer) Run(ctx context.Context, handler Handler) error {
	deliveries, err := c.ch.Consume(c.queue, consumerTag, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consumindo %s: %w", c.queue, err)
	}
	c.consuming.Store(true)
	defer c.consuming.Store(false)
	c.log.Info("consumindo", "queue", c.queue)

	// O SIGTERM não cancela os jobs na hora, só depois de ShutdownTimeout.
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()
	var jobs sync.WaitGroup

	for {
		select {
		case <-ctx.Done():
			c.shutdown(deliveries, &jobs, cancelJobs)
			return nil

		case d, ok := <-deliveries:
			if !ok {
				jobs.Wait()
				return errors.New("canal do RabbitMQ fechado")
			}
			jobs.Add(1)
			go func() {
				defer jobs.Done()
				c.handle(jobCtx, handler, d)
			}()
		}
	}
}

func (c *Consumer) shutdown(deliveries <-chan amqp.Delivery, jobs *sync.WaitGroup, cancelJobs func()) {
	c.log.Info("desligando: parando de consumir", "timeout", c.shutdownTimeout.String())
	// Se o Cancel falhar, o canal caiu e as mensagens sem ack já voltam para a fila.
	_ = c.ch.Cancel(consumerTag, false)
	go requeueAll(deliveries)

	finished := make(chan struct{})
	go func() {
		jobs.Wait()
		close(finished)
	}()

	select {
	case <-finished:
	case <-time.After(c.shutdownTimeout):
		c.log.Warn("prazo de desligamento vencido: cancelando jobs em curso")
		cancelJobs()
		<-finished
	}
}

// O canal precisa ser esvaziado até fechar, senão a biblioteca trava a conexão.
func requeueAll(deliveries <-chan amqp.Delivery) {
	for d := range deliveries {
		_ = d.Nack(false, true)
	}
}

func (c *Consumer) handle(ctx context.Context, handler Handler, d amqp.Delivery) {
	cmd, err := messaging.DecodeCommand(d.Body)
	if err != nil {
		c.log.Error("mensagem inválida, enviando para a DLQ", "err", err, "messageId", d.MessageId)
		_ = d.Nack(false, false)
		return
	}
	log := c.log.With("videoId", cmd.VideoID, "messageId", cmd.MessageID, "attempt", cmd.Attempt)

	if tp, ok := d.Headers["traceparent"].(string); ok {
		ctx = WithTraceparent(ctx, tp)
	}

	outcome, err := handler.Execute(ctx, cmd)
	switch {
	case shouldRequeue(err):
		log.Warn("devolvendo mensagem para a fila", "err", err)
		_ = d.Nack(false, true)

	case err != nil:
		log.Error("erro inesperado, enviando para a DLQ", "err", err)
		_ = d.Nack(false, false)

	case outcome == app.OutcomeRetry:
		c.scheduleRetry(ctx, log, d, cmd)

	case outcome == app.OutcomeExhausted:
		c.republish(ctx, log, d, c.queue+".dlq", publishing(ctx, messaging.TypeProcess, d.MessageId, cmd.VideoID, d.Body))

	default:
		_ = d.Ack(false)
	}
}

func shouldRequeue(err error) bool {
	return errors.Is(err, app.ErrPublish) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

func (c *Consumer) scheduleRetry(ctx context.Context, log *slog.Logger, d amqp.Delivery, cmd domain.ProcessCommand) {
	if cmd.Attempt > len(retrySuffixes) {
		log.Error("tentativa sem fila de espera, enviando para a DLQ")
		_ = d.Nack(false, false)
		return
	}
	next := c.events.NextAttempt(cmd)
	queue := c.queue + retrySuffixes[cmd.Attempt-1]
	c.republish(ctx, log, d, queue, publishing(ctx, next.Type, next.MessageID, next.CorrelationID, next.JSON()))
}

func (c *Consumer) republish(ctx context.Context, log *slog.Logger, d amqp.Delivery, queue string, msg amqp.Publishing) {
	if err := c.publisher.PublishRaw(ctx, "", queue, msg); err != nil {
		log.Warn("falha ao republicar, devolvendo para a fila", "queue", queue, "err", err)
		_ = d.Nack(false, true)
		return
	}
	log.Info("mensagem republicada", "queue", queue)
	_ = d.Ack(false)
}
