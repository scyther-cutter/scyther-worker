package main

import (
	"context"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/adapters/s3"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
	"github.com/scyther-cutter/scyther-worker/internal/testutil"
)

func lookup(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func baseEnv(t *testing.T) map[string]string {
	return map[string]string{
		"AMQP_URL":      "amqp://scyther:scyther@127.0.0.1:1", // porta 1: conexão recusada
		"REDIS_URL":     "redis://127.0.0.1:1",
		"S3_BUCKET":     "scyther-videos",
		"S3_ACCESS_KEY": "scyther",
		"S3_SECRET_KEY": "scyther-secret",
		"WORK_DIR":      t.TempDir(),
		"HTTP_ADDR":     "127.0.0.1:0",
		"LOG_LEVEL":     "error",
	}
}

func TestMainExitsWithCodeOneOnError(t *testing.T) {
	t.Setenv("AMQP_URL", "")
	var code int
	exit = func(c int) { code = c }
	t.Cleanup(func() { exit = os.Exit })

	main()

	if code != 1 {
		t.Fatalf("código de saída = %d, want 1", code)
	}
}

func TestRunFailsFastOnStartupProblems(t *testing.T) {
	aFile := filepath.Join(t.TempDir(), "arquivo")
	if err := os.WriteFile(aFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	cases := map[string]func(env map[string]string){
		"config inválida":            func(env map[string]string) { delete(env, "AMQP_URL") },
		"WORK_DIR dentro de arquivo": func(env map[string]string) { env["WORK_DIR"] = filepath.Join(aFile, "work") },
		"REDIS_URL inválida":         func(env map[string]string) { env["REDIS_URL"] = "nao-e-url" },
		"RabbitMQ fora do ar":        func(env map[string]string) {},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			env := baseEnv(t)
			change(env)
			if err := run(context.Background(), lookup(env)); err == nil {
				t.Fatal("esperava erro")
			}
		})
	}

	t.Run("perfil AWS inexistente", func(t *testing.T) {
		t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "config"))
		t.Setenv("AWS_PROFILE", "perfil-que-nao-existe")
		env := baseEnv(t)
		delete(env, "S3_ACCESS_KEY")
		if err := run(context.Background(), lookup(env)); err == nil {
			t.Fatal("esperava erro")
		}
	})
}

func TestNewLoggerFallsBackToInfo(t *testing.T) {
	log := newLogger("barulhento")
	if !log.Enabled(context.Background(), slog.LevelInfo) || log.Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("nível inválido deve cair para info")
	}
}

func TestRunEndToEnd(t *testing.T) {
	amqpURL := testutil.StartRabbit(t)
	s3cfg := testutil.StartS3(t)
	env := baseEnv(t)
	env["AMQP_URL"] = amqpURL
	env["REDIS_URL"] = testutil.StartRedis(t)
	env["S3_ENDPOINT"] = s3cfg.Endpoint
	env["S3_USE_PATH_STYLE"] = "true"

	t.Run("falha se não conseguir abrir os canais", func(t *testing.T) {
		broken := maps.Clone(env)
		broken["AMQP_URL"] = amqpURL + "?channel_max=1" // só cabe o canal do publisher
		if err := run(context.Background(), lookup(broken)); err == nil {
			t.Fatal("esperava erro ao abrir o canal do consumer")
		}
	})

	t.Run("falha se a porta HTTP estiver ocupada", func(t *testing.T) {
		busy, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer busy.Close()
		withBusyPort := maps.Clone(env)
		withBusyPort["HTTP_ADDR"] = busy.Addr().String()
		if err := run(context.Background(), lookup(withBusyPort)); err == nil {
			t.Fatal("esperava erro com a porta ocupada")
		}
	})

	t.Run("processa um vídeo e desliga", func(t *testing.T) {
		env["HTTP_ADDR"] = freeAddr(t)
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() { result <- run(ctx, lookup(env)) }()
		waitReady(t, "http://"+env["HTTP_ADDR"]+"/readyz")

		conn := testutil.Dial(t, amqpURL)
		events := testutil.ObserveEvents(t, conn)
		putSample(t, s3cfg)
		testutil.PublishCommand(t, conn, testutil.ReadExample(t, "cmd.video.process.json"), nil)

		for _, want := range []string{messaging.TypeProcessingStarted, messaging.TypeCompleted} {
			select {
			case d := <-events:
				if d.Type != want {
					t.Fatalf("evento = %s, want %s: %s", d.Type, want, d.Body)
				}
			case <-time.After(60 * time.Second):
				t.Fatalf("sem %s em 60 s", want)
			}
		}

		cancel()
		if err := <-result; err != nil {
			t.Fatalf("run: %v", err)
		}
	})
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func waitReady(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := http.Get(url); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("worker não ficou pronto em 30 s")
}

func putSample(t *testing.T, cfg s3.Config) {
	t.Helper()
	storage, err := s3.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open("../../test/testdata/sample.mp4")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	key := "uploads/7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01/source"
	if err := storage.Put(context.Background(), key, f); err != nil {
		t.Fatal(err)
	}
}
