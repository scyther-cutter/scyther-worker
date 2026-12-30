package messaging_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
	"github.com/scyther-cutter/scyther-worker/internal/testutil"
)

var fixedNow = time.Date(2026, 12, 1, 14, 4, 40, 0, time.UTC)

func factory() messaging.Factory {
	return messaging.Factory{
		NewID: func() string { return "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b" },
		Now:   func() time.Time { return fixedNow },
	}
}

func decodeExample(t *testing.T) domain.ProcessCommand {
	t.Helper()
	cmd, err := messaging.DecodeCommand(testutil.ReadExample(t, "cmd.video.process.json"))
	if err != nil {
		t.Fatalf("DecodeCommand: %v", err)
	}
	return cmd
}

func TestDecodeCommandFromContractExample(t *testing.T) {
	cmd := decodeExample(t)

	execution := 0
	want := domain.ProcessCommand{
		VideoID:          "3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01",
		Execution:        &execution,
		UserID:           "7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
		UserEmail:        "lucas@example.com",
		SourceKey:        "uploads/7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01/source",
		FPS:              1,
		FrameFormat:      domain.FrameJPEG,
		OriginalFilename: "aula1.mp4",
		Attempt:          1,
		MessageID:        "c0a8012e-5f3b-4e2a-9d1c-6b7a8e9f0a1b",
	}
	if !reflect.DeepEqual(cmd, want) {
		t.Fatalf("got %+v\nwant %+v", cmd, want)
	}
}

func TestDecodeCommandIgnoresUnknownFields(t *testing.T) {
	body := strings.Replace(string(testutil.ReadExample(t, "cmd.video.process.json")),
		`"fps": 1,`, `"fps": 1, "campoNovo": true,`, 1)
	if _, err := messaging.DecodeCommand([]byte(body)); err != nil {
		t.Fatalf("an unknown field must be ignored, got %v", err)
	}
}

func TestDecodeCommandRejectsInvalid(t *testing.T) {
	example := string(testutil.ReadExample(t, "cmd.video.process.json"))
	cases := map[string]string{
		"JSON quebrado":      `{"messageId":`,
		"wrong type":         strings.Replace(example, `"type": "cmd.video.process"`, `"type": "evt.video.failed"`, 1),
		"wrong version":      strings.Replace(example, `"version": 1`, `"version": 2`, 1),
		"fps out of range":   strings.Replace(example, `"fps": 1`, `"fps": 30`, 1),
		"invalid format":     strings.Replace(example, `"JPEG"`, `"GIF"`, 1),
		"no videoId":         strings.Replace(example, `"videoId": "3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01",`, ``, 1),
		"negative execution": strings.Replace(example, `"execution": 0`, `"execution": -1`, 1),
		"attempt zero":       strings.Replace(example, `"attempt": 1`, `"attempt": 0`, 1),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := messaging.DecodeCommand([]byte(body))
			if !errors.Is(err, messaging.ErrInvalidMessage) {
				t.Fatalf("expected ErrInvalidMessage, got %v", err)
			}
		})
	}
}

func TestProcessingStartedFollowsContract(t *testing.T) {
	env := factory().ProcessingStarted(decodeExample(t))
	if env.Type != messaging.TypeProcessingStarted {
		t.Fatalf("type = %s", env.Type)
	}
	testutil.AssertMatchesSchema(t, "evt.video.processing-started.v1", mustJSON(t, env))
}

func TestCompletedFollowsContract(t *testing.T) {
	cmd := decodeExample(t)
	env := factory().Completed(cmd, domain.Result{
		FrameCount:   312,
		ZipKey:       cmd.ZipKey(),
		ZipSizeBytes: 50331648,
		ThumbnailKey: cmd.ThumbnailKey(),
		Duration:     312400 * time.Millisecond,
	})

	b := mustJSON(t, env)
	testutil.AssertMatchesSchema(t, "evt.video.completed.v1", b)
	if !strings.Contains(string(b), `"durationSeconds":312.4`) {
		t.Fatalf("durationSeconds must be in seconds: %s", b)
	}
	if env.CorrelationID != cmd.VideoID || env.Attempt != cmd.Attempt {
		t.Fatalf("correlationId and attempt must come from the command: %+v", env)
	}
}

func TestFailedFollowsContract(t *testing.T) {
	cmd := decodeExample(t)
	cmd.Attempt = 3
	env := factory().Failed(cmd, domain.NewProcessingError(domain.CodeSourceNotFound, errors.New("404")))

	b := mustJSON(t, env)
	testutil.AssertMatchesSchema(t, "evt.video.failed.v1", b)
	if !strings.Contains(string(b), `"errorMessage":"O vídeo original não está mais disponível."`) {
		t.Fatalf("errorMessage must be the friendly message: %s", b)
	}
}

func TestEventsRepeatTheExecutionOfTheCommand(t *testing.T) {
	withExecution := decodeExample(t)
	execution := 2
	withExecution.Execution = &execution
	withoutExecution := decodeExample(t)
	withoutExecution.Execution = nil

	cases := map[string]struct {
		cmd  domain.ProcessCommand
		want any
	}{
		"with execution":    {withExecution, float64(2)},
		"without execution": {withoutExecution, nil},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			envelopes := []messaging.Envelope{
				factory().ProcessingStarted(c.cmd),
				factory().Completed(c.cmd, domain.Result{
					FrameCount: 1, ZipKey: c.cmd.ZipKey(), ZipSizeBytes: 1, ThumbnailKey: c.cmd.ThumbnailKey(), Duration: time.Second,
				}),
				factory().Failed(c.cmd, domain.NewProcessingError(domain.CodeFFmpeg, nil)),
				factory().NextAttempt(c.cmd),
			}
			for _, env := range envelopes {
				testutil.AssertMatchesSchema(t, env.Type+".v1", env.JSON())
				var message struct {
					Payload map[string]any `json:"payload"`
				}
				if err := json.Unmarshal(env.JSON(), &message); err != nil {
					t.Fatal(err)
				}
				if got := message.Payload["execution"]; got != c.want {
					t.Errorf("%s: execution = %v, want %v", env.Type, got, c.want)
				}
			}
		})
	}
}

func TestProgressFollowsContract(t *testing.T) {
	b := messaging.Progress("3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01", 68, fixedNow)
	testutil.AssertMatchesSchema(t, "progress.v1", b)
}

func TestNextAttemptIncrementsAttemptWithNewMessageID(t *testing.T) {
	cmd := decodeExample(t)

	env := factory().NextAttempt(cmd)

	body := env.JSON()
	testutil.AssertMatchesSchema(t, "cmd.video.process.v1", body)
	next, err := messaging.DecodeCommand(body)
	if err != nil {
		t.Fatalf("DecodeCommand: %v", err)
	}
	if next.Attempt != 2 || next.MessageID != "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b" {
		t.Fatalf("attempt = %d, messageId = %s; want 2 and a new id", next.Attempt, next.MessageID)
	}
	next.Attempt, next.MessageID = cmd.Attempt, cmd.MessageID
	if !reflect.DeepEqual(next, cmd) {
		t.Fatalf("the rest of the command must be preserved:\n%+v\n%+v", next, cmd)
	}
}

func TestEnvelopeJSONPanicsOnUnserializablePayload(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic with a payload that cannot become JSON")
		}
	}()
	messaging.Envelope{Payload: make(chan int)}.JSON()
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
