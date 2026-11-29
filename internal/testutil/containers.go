package testutil

import (
	"context"
	"strings"
	"testing"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
	"github.com/testcontainers/testcontainers-go"
	tcrabbit "github.com/testcontainers/testcontainers-go/modules/rabbitmq"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/scyther-cutter/scyther-worker/internal/adapters/s3"
)

const (
	Exchange = "scyther.events"
	Queue    = "scyther-worker.process"
)

func skipShort(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("teste de integração: rode sem -short")
	}
}

func StartRedis(t *testing.T) string {
	t.Helper()
	skipShort(t)
	ctx := context.Background()
	c, err := tcredis.Run(ctx, "redis:7.4-alpine")
	if err != nil {
		t.Fatalf("subindo Redis: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })
	url, err := c.ConnectionString(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return url
}

func StartRabbit(t *testing.T) string {
	t.Helper()
	skipShort(t)
	ctx := context.Background()
	c, err := tcrabbit.Run(ctx, "rabbitmq:4.2-management-alpine")
	if err != nil {
		t.Fatalf("subindo RabbitMQ: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })
	url, err := c.AmqpURL(ctx)
	if err != nil {
		t.Fatal(err)
	}
	DeclareTopology(t, Dial(t, url))
	return url
}

func Dial(t *testing.T, url string) *amqp091.Connection {
	t.Helper()
	conn, err := amqp091.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func ObserveEvents(t *testing.T, conn *amqp091.Connection) <-chan amqp091.Delivery {
	t.Helper()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(q.Name, "evt.video.*", Exchange, false, nil); err != nil {
		t.Fatal(err)
	}
	events, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return events
}

func PublishCommand(t *testing.T, conn *amqp091.Connection, body []byte, headers amqp091.Table) {
	t.Helper()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	msg := amqp091.Publishing{ContentType: "application/json", DeliveryMode: amqp091.Persistent, Headers: headers, Body: body}
	if err := ch.PublishWithContext(context.Background(), Exchange, "cmd.video.process", false, false, msg); err != nil {
		t.Fatal(err)
	}
}

func DeclareTopology(t *testing.T, conn *amqp091.Connection) {
	t.Helper()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	quorum := func(extra amqp091.Table) amqp091.Table {
		args := amqp091.Table{"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish"}
		for k, v := range extra {
			args[k] = v
		}
		return args
	}

	must(ch.ExchangeDeclare(Exchange, "topic", true, false, false, false, nil))
	_, err = ch.QueueDeclare(Queue, true, false, false, false, quorum(amqp091.Table{
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": Queue + ".dlq", "x-delivery-limit": 10,
	}))
	must(err)
	for suffix, ttl := range map[string]int{".retry.5s": 5000, ".retry.30s": 30000} {
		_, err = ch.QueueDeclare(Queue+suffix, true, false, false, false, quorum(amqp091.Table{
			"x-message-ttl": ttl, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": Queue,
		}))
		must(err)
	}
	_, err = ch.QueueDeclare(Queue+".dlq", true, false, false, false, amqp091.Table{"x-queue-type": "quorum"})
	must(err)
	must(ch.QueueBind(Queue, "cmd.video.process", Exchange, false, nil))
}

func StartS3(t *testing.T) s3.Config {
	t.Helper()
	skipShort(t)
	ctx := context.Background()
	c, err := testcontainers.Run(ctx, "rustfs/rustfs:1.0.5",
		testcontainers.WithEnv(map[string]string{
			"RUSTFS_ACCESS_KEY": "scyther",
			"RUSTFS_SECRET_KEY": "scyther-secret",
			"RUSTFS_ADDRESS":    ":9000",
		}),
		testcontainers.WithExposedPorts("9000/tcp"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("9000/tcp")),
	)
	if err != nil {
		t.Fatalf("subindo RustFS: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })
	endpoint, err := c.PortEndpoint(ctx, "9000/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}

	cfg := s3.Config{
		Endpoint:     endpoint,
		Region:       "us-east-1",
		Bucket:       "scyther-videos",
		AccessKey:    "scyther",
		SecretKey:    "scyther-secret",
		UsePathStyle: true,
	}
	storage, err := s3.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	// O RustFS abre a porta antes de estar pronto e responde 503 por alguns instantes.
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := storage.CreateBucket(ctx)
		if err == nil || strings.Contains(err.Error(), "BucketAlreadyOwnedByYou") {
			return cfg
		}
		if time.Now().After(deadline) {
			t.Fatalf("criando bucket: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
