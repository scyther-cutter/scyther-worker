package config

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AMQPURL         string
	AMQPQueue       string
	AMQPExchange    string
	S3Endpoint      string
	S3Region        string
	S3Bucket        string
	S3AccessKey     string
	S3SecretKey     string
	S3UsePathStyle  bool
	RedisURL        string
	ProgressTTL     time.Duration
	Concurrency     int
	FFmpegThreads   int
	WorkDir         string
	MaxSizeBytes    int64
	MaxDuration     time.Duration
	HTTPAddr        string
	ShutdownTimeout time.Duration
	LogLevel        string
	ServiceName     string
	OTLPEndpoint    string
}

func Load(lookup func(string) (string, bool), numCPU int) (Config, error) {
	r := reader{lookup: lookup}

	cfg := Config{
		AMQPURL:         r.required("AMQP_URL"),
		AMQPQueue:       r.str("AMQP_QUEUE", "scyther-worker.process"),
		AMQPExchange:    r.str("AMQP_EXCHANGE", "scyther.events"),
		S3Endpoint:      r.str("S3_ENDPOINT", ""),
		S3Region:        r.str("S3_REGION", "us-east-1"),
		S3Bucket:        r.required("S3_BUCKET"),
		S3AccessKey:     r.str("S3_ACCESS_KEY", ""),
		S3SecretKey:     r.str("S3_SECRET_KEY", ""),
		S3UsePathStyle:  r.boolean("S3_USE_PATH_STYLE", false),
		RedisURL:        r.required("REDIS_URL"),
		ProgressTTL:     r.duration("PROGRESS_TTL", time.Hour),
		Concurrency:     r.positiveInt("WORKER_CONCURRENCY", numCPU),
		WorkDir:         r.str("WORK_DIR", "/work"),
		MaxSizeBytes:    int64(r.positiveInt("MAX_SIZE_BYTES", 2<<30)),
		MaxDuration:     r.duration("MAX_DURATION", 30*time.Minute),
		HTTPAddr:        r.str("HTTP_ADDR", ":8080"),
		ShutdownTimeout: r.duration("SHUTDOWN_TIMEOUT", 5*time.Minute),
		LogLevel:        r.str("LOG_LEVEL", "info"),
		ServiceName:     r.str("OTEL_SERVICE_NAME", "scyther-worker"),
		OTLPEndpoint:    strings.TrimRight(r.str("OTEL_EXPORTER_OTLP_ENDPOINT", ""), "/"),
	}
	if cfg.Concurrency > 0 {
		cfg.FFmpegThreads = max(1, numCPU/cfg.Concurrency)
	}

	return cfg, errors.Join(r.errs...)
}

type reader struct {
	lookup func(string) (string, bool)
	errs   []error
}

func (r *reader) str(key, def string) string {
	if v, ok := r.lookup(key); ok && v != "" {
		return v
	}
	return def
}

func (r *reader) required(key string) string {
	v := r.str(key, "")
	if v == "" {
		r.errs = append(r.errs, fmt.Errorf("%s é obrigatória", key))
	}
	return v
}

func (r *reader) positiveInt(key string, def int) int {
	v := r.str(key, "")
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		r.errs = append(r.errs, fmt.Errorf("%s deve ser um inteiro positivo, veio %q", key, v))
		return def
	}
	return n
}

func (r *reader) duration(key string, def time.Duration) time.Duration {
	v := r.str(key, "")
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		r.errs = append(r.errs, fmt.Errorf("%s deve ser uma duração como 30s ou 10m, veio %q", key, v))
		return def
	}
	return d
}

func (r *reader) boolean(key string, def bool) bool {
	v := r.str(key, "")
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s deve ser true ou false, veio %q", key, v))
		return def
	}
	return b
}
