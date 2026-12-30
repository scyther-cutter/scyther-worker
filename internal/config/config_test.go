package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/config"
)

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func required() map[string]string {
	return map[string]string{
		"AMQP_URL":  "amqp://scyther:scyther@localhost:5672",
		"REDIS_URL": "redis://localhost:6379",
		"S3_BUCKET": "scyther-videos",
	}
}

func TestLoadAppliesDefaults(t *testing.T) {
	cfg, err := config.Load(env(required()), 8)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AMQPQueue != "scyther-worker.process" || cfg.AMQPExchange != "scyther.events" {
		t.Errorf("wrong default queue/exchange: %+v", cfg)
	}
	if cfg.Concurrency != 8 {
		t.Errorf("default concurrency must be the CPU count, got %d", cfg.Concurrency)
	}
	if cfg.MaxSizeBytes != 2<<30 || cfg.MaxDuration != 30*time.Minute {
		t.Errorf("wrong default limits: %d / %v", cfg.MaxSizeBytes, cfg.MaxDuration)
	}
	if cfg.ServiceName != "scyther-worker" || cfg.OTLPEndpoint != "" {
		t.Errorf("wrong default tracing: %q %q", cfg.ServiceName, cfg.OTLPEndpoint)
	}
	if cfg.WorkDir != "/work" || cfg.HTTPAddr != ":8080" || cfg.S3Region != "us-east-1" {
		t.Errorf("wrong defaults: %+v", cfg)
	}
}

func TestLoadReadsOverrides(t *testing.T) {
	m := required()
	m["WORKER_CONCURRENCY"] = "3"
	m["MAX_SIZE_BYTES"] = "1000"
	m["MAX_DURATION"] = "10m"
	m["S3_USE_PATH_STYLE"] = "true"
	m["SHUTDOWN_TIMEOUT"] = "90s"
	m["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://alloy:4318/"

	cfg, err := config.Load(env(m), 8)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Concurrency != 3 || cfg.MaxSizeBytes != 1000 || cfg.MaxDuration != 10*time.Minute ||
		!cfg.S3UsePathStyle || cfg.ShutdownTimeout != 90*time.Second {
		t.Errorf("overrides not applied: %+v", cfg)
	}
	if cfg.OTLPEndpoint != "http://alloy:4318" {
		t.Errorf("OTLP endpoint without the trailing slash, got %q", cfg.OTLPEndpoint)
	}
}

func TestLoadFFmpegThreadsSplitsCPUs(t *testing.T) {
	m := required()
	m["WORKER_CONCURRENCY"] = "4"
	cfg, _ := config.Load(env(m), 8)
	if cfg.FFmpegThreads != 2 {
		t.Errorf("8 CPUs / 4 jobs = 2 threads, got %d", cfg.FFmpegThreads)
	}

	m["WORKER_CONCURRENCY"] = "16"
	cfg, _ = config.Load(env(m), 8)
	if cfg.FFmpegThreads != 1 {
		t.Errorf("minimum of 1 thread, got %d", cfg.FFmpegThreads)
	}
}

func TestLoadReportsAllProblems(t *testing.T) {
	m := map[string]string{"WORKER_CONCURRENCY": "zero", "MAX_DURATION": "muito", "S3_USE_PATH_STYLE": "talvez"}
	_, err := config.Load(env(m), 8)
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"AMQP_URL", "REDIS_URL", "S3_BUCKET", "WORKER_CONCURRENCY", "MAX_DURATION", "S3_USE_PATH_STYLE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error should mention %s: %v", want, err)
		}
	}
}
