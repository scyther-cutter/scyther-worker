package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"
	goredis "github.com/redis/go-redis/v9"

	"github.com/scyther-cutter/scyther-worker/internal/adapters/amqp"
	"github.com/scyther-cutter/scyther-worker/internal/adapters/ffmpeg"
	"github.com/scyther-cutter/scyther-worker/internal/adapters/httpserver"
	"github.com/scyther-cutter/scyther-worker/internal/adapters/redis"
	"github.com/scyther-cutter/scyther-worker/internal/adapters/s3"
	"github.com/scyther-cutter/scyther-worker/internal/app"
	"github.com/scyther-cutter/scyther-worker/internal/config"
	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
	"github.com/scyther-cutter/scyther-worker/internal/observability"
)

var exit = os.Exit

func main() {
	if err := run(context.Background(), os.LookupEnv); err != nil {
		slog.Error("worker stopped with an error", "err", err)
		exit(1)
	}
}

func run(parent context.Context, lookup func(string) (string, bool)) error {
	cfg, err := config.Load(lookup, runtime.NumCPU())
	if err != nil {
		return fmt.Errorf("invalid configuration:\n%w", err)
	}
	log := newLogger(cfg.LogLevel)

	ctx, stop := signal.NotifyContext(parent, syscall.SIGTERM, os.Interrupt)
	defer stop()

	shutdownTracing := observability.StartTracing(ctx, cfg.ServiceName, cfg.OTLPEndpoint, log)
	defer func() { _ = shutdownTracing(context.WithoutCancel(ctx)) }()
	metrics := observability.NewMetrics()

	if err := os.MkdirAll(cfg.WorkDir, 0o700); err != nil {
		return fmt.Errorf("creating WORK_DIR: %w", err)
	}

	storage, err := s3.New(ctx, s3.Config{
		Endpoint:     cfg.S3Endpoint,
		Region:       cfg.S3Region,
		Bucket:       cfg.S3Bucket,
		AccessKey:    cfg.S3AccessKey,
		SecretKey:    cfg.S3SecretKey,
		UsePathStyle: cfg.S3UsePathStyle,
	})
	if err != nil {
		return err
	}

	redisOpts, err := goredis.ParseURL(cfg.RedisURL)
	if err != nil {
		return fmt.Errorf("REDIS_URL: %w", err)
	}
	redisClient := goredis.NewClient(redisOpts)
	defer redisClient.Close()

	conn, err := amqp091.Dial(cfg.AMQPURL)
	if err != nil {
		return fmt.Errorf("connecting to RabbitMQ: %w", err)
	}
	defer conn.Close()

	events := messaging.Factory{NewID: uuid.NewString, Now: time.Now}
	publisher, consumer, err := amqp.Open(conn, cfg.AMQPExchange, amqp.ConsumerConfig{
		Queue:           cfg.AMQPQueue,
		Concurrency:     cfg.Concurrency,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Metrics:         metrics,
	}, events, log)
	if err != nil {
		return err
	}

	processVideo := app.NewProcessVideo(app.Deps{
		Storage:   storage,
		Publisher: publisher,
		Progress:  redis.NewProgressSink(redisClient, cfg.ProgressTTL),
		Probe:     ffmpeg.NewProbe(),
		Extractor: ffmpeg.NewExtractor(cfg.FFmpegThreads),
		Limits: domain.Limits{
			MaxSizeBytes: cfg.MaxSizeBytes,
			MaxDuration:  cfg.MaxDuration,
		},
		WorkDir: cfg.WorkDir,
		Events:  events,
		Logger:  log,
	})

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("opening HTTP_ADDR: %w", err)
	}
	srv := &http.Server{Handler: httpserver.Handler(consumer.Consuming, metrics.Handler()), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Shutdown(context.WithoutCancel(ctx))

	log.Info("scyther-worker started", "concurrency", cfg.Concurrency, "ffmpegThreads", cfg.FFmpegThreads)
	return consumer.Run(ctx, processVideo)
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}
