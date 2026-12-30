package app_test

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/app"
	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
	"github.com/scyther-cutter/scyther-worker/internal/ports"
)

type fakeStorage struct {
	mu          sync.Mutex
	size        int64
	headErr     error
	downloadErr error
	uploadErr   error
	putErr      error
	objects     map[string][]byte
}

func (s *fakeStorage) Head(context.Context, string) (int64, error) { return s.size, s.headErr }

func (s *fakeStorage) Download(_ context.Context, _ string, dst string) error {
	if s.downloadErr != nil {
		return s.downloadErr
	}
	return os.WriteFile(dst, []byte("video"), 0o600)
}

func (s *fakeStorage) UploadStream(_ context.Context, key string, r io.Reader) (int64, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return 0, err
	}
	if s.uploadErr != nil {
		return 0, s.uploadErr
	}
	s.store(key, b)
	return int64(len(b)), nil
}

func (s *fakeStorage) Put(_ context.Context, key string, r io.Reader) error {
	if s.putErr != nil {
		return s.putErr
	}
	b, err := io.ReadAll(r)
	s.store(key, b)
	return err
}

func (s *fakeStorage) store(key string, b []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.objects == nil {
		s.objects = map[string][]byte{}
	}
	s.objects[key] = b
}

type fakePublisher struct {
	failOn string
	events []messaging.Envelope
}

func (p *fakePublisher) Publish(_ context.Context, key string, env messaging.Envelope) error {
	if key == p.failOn {
		return errors.New("broker down")
	}
	if key != env.Type {
		return fmt.Errorf("routing key %s differs from type %s", key, env.Type)
	}
	p.events = append(p.events, env)
	return nil
}

func (p *fakePublisher) types() []string {
	var out []string
	for _, e := range p.events {
		out = append(out, e.Type)
	}
	return out
}

type fakeProgress struct {
	err      error
	reported []int
}

func (p *fakeProgress) Report(_ context.Context, _ string, pct int) error {
	p.reported = append(p.reported, pct)
	return p.err
}

type fakeProbe struct {
	info domain.MediaInfo
	err  error
}

func (p *fakeProbe) Probe(context.Context, string) (domain.MediaInfo, error) { return p.info, p.err }

type fakeExtractor struct {
	frames       int
	removeOutDir bool
	thumbNoFile  bool
	extractErr   error
	thumbErr     error
	gotFPS       float64
	gotThumbAt   time.Duration
	reportOutput time.Duration
}

func (e *fakeExtractor) Extract(_ context.Context, _ string, fps float64, f domain.FrameFormat, outDir string, onProgress func(time.Duration)) error {
	e.gotFPS = fps
	if e.extractErr != nil {
		return e.extractErr
	}
	for i := 1; i <= e.frames; i++ {
		name := filepath.Join(outDir, fmt.Sprintf("frame_%05d.%s", i, f.Extension()))
		if err := os.WriteFile(name, []byte(fmt.Sprintf("frame %d", i)), 0o600); err != nil {
			return err
		}
	}
	onProgress(e.reportOutput)
	if e.removeOutDir {
		return os.RemoveAll(outDir)
	}
	return nil
}

func (e *fakeExtractor) Thumbnail(_ context.Context, _, dst string, at time.Duration) error {
	e.gotThumbAt = at
	if e.thumbErr != nil || e.thumbNoFile {
		return e.thumbErr
	}
	return os.WriteFile(dst, []byte("thumb"), 0o600)
}

type harness struct {
	storage   *fakeStorage
	publisher *fakePublisher
	progress  *fakeProgress
	probe     *fakeProbe
	extractor *fakeExtractor
	workDir   string
	deps      app.Deps
	uc        *app.ProcessVideo
}

func newHarness(t *testing.T) *harness {
	h := &harness{
		storage:   &fakeStorage{size: 1000},
		publisher: &fakePublisher{},
		progress:  &fakeProgress{},
		probe:     &fakeProbe{info: domain.MediaInfo{Duration: 100 * time.Second}},
		extractor: &fakeExtractor{frames: 3, reportOutput: 50 * time.Second},
		workDir:   t.TempDir(),
	}
	h.deps = app.Deps{
		Storage:   h.storage,
		Publisher: h.publisher,
		Progress:  h.progress,
		Probe:     h.probe,
		Extractor: h.extractor,
		Limits:    domain.Limits{MaxSizeBytes: 2000, MaxDuration: 30 * time.Minute},
		WorkDir:   h.workDir,
		Events: messaging.Factory{
			NewID: func() string { return "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b" },
			Now:   time.Now,
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	h.uc = app.NewProcessVideo(h.deps)
	return h
}

func command(attempt int) domain.ProcessCommand {
	return domain.ProcessCommand{
		VideoID:          "3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01",
		UserID:           "7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
		UserEmail:        "lucas@example.com",
		SourceKey:        "uploads/7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01/source",
		FPS:              2,
		FrameFormat:      domain.FrameJPEG,
		OriginalFilename: "aula1.mp4",
		Attempt:          attempt,
	}
}

func (h *harness) run(t *testing.T, cmd domain.ProcessCommand) (app.Outcome, error) {
	t.Helper()
	outcome, err := h.uc.Execute(context.Background(), cmd)
	entries, _ := os.ReadDir(h.workDir)
	if len(entries) != 0 {
		t.Errorf("the work directory must be cleaned, %d entry(ies) left", len(entries))
	}
	return outcome, err
}

func (h *harness) assertFailedWith(t *testing.T, outcome app.Outcome, err error, code domain.ErrorCode) {
	t.Helper()
	h.assertFinalFailure(t, app.OutcomeFailed, outcome, err, code)
}

func (h *harness) assertFinalFailure(t *testing.T, want, outcome app.Outcome, err error, code domain.ErrorCode) {
	t.Helper()
	if err != nil || outcome != want {
		t.Fatalf("expected %v without error, got %v / %v", want, outcome, err)
	}
	last := h.publisher.events[len(h.publisher.events)-1]
	if last.Type != messaging.TypeFailed {
		t.Fatalf("last event = %s, want %s", last.Type, messaging.TypeFailed)
	}
	b, _ := json.Marshal(last.Payload)
	if !bytes.Contains(b, []byte(`"errorCode":"`+string(code)+`"`)) {
		t.Fatalf("payload without errorCode %s: %s", code, b)
	}
}

func TestProcessVideoHappyPath(t *testing.T) {
	h := newHarness(t)
	cmd := command(1)

	outcome, err := h.run(t, cmd)
	if err != nil || outcome != app.OutcomeCompleted {
		t.Fatalf("expected OutcomeCompleted, got %v / %v", outcome, err)
	}

	if got := h.publisher.types(); len(got) != 2 || got[0] != messaging.TypeProcessingStarted || got[1] != messaging.TypeCompleted {
		t.Fatalf("events = %v", got)
	}
	if h.extractor.gotFPS != 2 {
		t.Errorf("fps passed on = %v, want 2", h.extractor.gotFPS)
	}
	if h.extractor.gotThumbAt != 10*time.Second {
		t.Errorf("thumbnail at %v, want 10%% of the duration (10s)", h.extractor.gotThumbAt)
	}
	if string(h.storage.objects[cmd.ThumbnailKey()]) != "thumb" {
		t.Error("the thumbnail was not uploaded to the deterministic key")
	}

	zipBytes := h.storage.objects[cmd.ZipKey()]
	zr, err := zip.NewReader(bytes.NewReader(zipBytes), int64(len(zipBytes)))
	if err != nil {
		t.Fatalf("invalid zip: %v", err)
	}
	if len(zr.File) != 3 {
		t.Fatalf("zip with %d files, want 3", len(zr.File))
	}
	for i, f := range zr.File {
		if want := fmt.Sprintf("frame_%05d.jpg", i+1); f.Name != want {
			t.Errorf("file %d = %s, want %s", i, f.Name, want)
		}
		if f.Method != zip.Store {
			t.Errorf("%s must use Store, used %d", f.Name, f.Method)
		}
	}

	var payload map[string]any
	b, _ := json.Marshal(h.publisher.events[1].Payload)
	_ = json.Unmarshal(b, &payload)
	if payload["frameCount"] != float64(3) || payload["zipSizeBytes"] != float64(len(zipBytes)) || payload["durationSeconds"] != float64(100) {
		t.Errorf("wrong completed payload: %s", b)
	}

	if got := h.progress.reported; len(got) < 2 || got[0] != 50 || got[len(got)-1] != 100 {
		t.Errorf("progress = %v, want [50 ... 100]", got)
	}
}

func TestProcessVideoOfPreviousExecutionKeepsTheZipOfTheCurrentOne(t *testing.T) {
	h := newHarness(t)
	current, previous := command(1), command(1)
	currentExecution, previousExecution := 1, 0
	current.Execution, previous.Execution = &currentExecution, &previousExecution

	if _, err := h.run(t, current); err != nil {
		t.Fatal(err)
	}
	h.extractor.frames = 5
	if _, err := h.run(t, previous); err != nil {
		t.Fatal(err)
	}

	zipBytes := h.storage.objects[current.ZipKey()]
	zr, err := zip.NewReader(bytes.NewReader(zipBytes), int64(len(zipBytes)))
	if err != nil {
		t.Fatalf("invalid zip: %v", err)
	}
	if len(zr.File) != 3 {
		t.Fatalf("zip of the current execution with %d files, want 3", len(zr.File))
	}
}

func TestProcessVideoNonRetryableFailures(t *testing.T) {
	cases := []struct {
		name  string
		setup func(h *harness)
		code  domain.ErrorCode
	}{
		{"source does not exist", func(h *harness) { h.storage.headErr = ports.ErrNotFound }, domain.CodeSourceNotFound},
		{"source vanishes during download", func(h *harness) { h.storage.downloadErr = ports.ErrNotFound }, domain.CodeSourceNotFound},
		{"too large", func(h *harness) { h.storage.size = 2001 }, domain.CodeTooLarge},
		{"not a video", func(h *harness) { h.probe.err = ports.ErrInvalidMedia }, domain.CodeInvalidMedia},
		{"too long", func(h *harness) { h.probe.info.Duration = time.Hour }, domain.CodeTooLong},
		{"no frame", func(h *harness) { h.extractor.frames = 0 }, domain.CodeInvalidMedia},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			c.setup(h)
			outcome, err := h.run(t, command(1))
			h.assertFailedWith(t, outcome, err, c.code)
		})
	}
}

func TestProcessVideoRetryableFailureWithAttemptsLeft(t *testing.T) {
	cases := map[string]func(h *harness){
		"ffmpeg fails":    func(h *harness) { h.extractor.extractErr = errors.New("exit 1") },
		"thumbnail fails": func(h *harness) { h.extractor.thumbErr = errors.New("exit 1") },
		"S3 down on head": func(h *harness) { h.storage.headErr = errors.New("timeout") },
		"download fails":  func(h *harness) { h.storage.downloadErr = errors.New("timeout") },
		"zip upload":      func(h *harness) { h.storage.uploadErr = errors.New("timeout") },
		"thumbnail put":   func(h *harness) { h.storage.putErr = errors.New("timeout") },
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			setup(h)
			outcome, err := h.run(t, command(2))
			if err != nil || outcome != app.OutcomeRetry {
				t.Fatalf("expected OutcomeRetry, got %v / %v", outcome, err)
			}
			for _, e := range h.publisher.events {
				if e.Type == messaging.TypeFailed {
					t.Fatal("a recoverable failure with attempts left must not emit evt.video.failed")
				}
			}
		})
	}
}

func TestProcessVideoRetryableFailureOnLastAttempt(t *testing.T) {
	h := newHarness(t)
	h.extractor.extractErr = errors.New("exit 1")

	outcome, err := h.run(t, command(3))
	h.assertFinalFailure(t, app.OutcomeExhausted, outcome, err, domain.CodeFFmpeg)
}

func TestProcessVideoPublishFailureIsUnexpected(t *testing.T) {
	for _, key := range []string{messaging.TypeProcessingStarted, messaging.TypeCompleted, messaging.TypeFailed} {
		t.Run(key, func(t *testing.T) {
			h := newHarness(t)
			h.publisher.failOn = key
			h.probe.err = nil
			if key == messaging.TypeFailed {
				h.probe.err = ports.ErrInvalidMedia
			}
			_, err := h.run(t, command(1))
			if !errors.Is(err, app.ErrPublish) {
				t.Fatalf("expected ErrPublish, got %v", err)
			}
		})
	}
}

func TestProcessVideoUnexpectedProbeError(t *testing.T) {
	h := newHarness(t)
	h.probe.err = errors.New("ffprobe not found")

	_, err := h.run(t, command(1))
	if err == nil || errors.Is(err, app.ErrPublish) {
		t.Fatalf("an unexpected probe error must come back as a plain error, got %v", err)
	}
}

func TestProcessVideoIgnoresProgressFailures(t *testing.T) {
	h := newHarness(t)
	h.progress.err = errors.New("redis down")

	outcome, err := h.run(t, command(1))
	if err != nil || outcome != app.OutcomeCompleted {
		t.Fatalf("a Redis failure must not fail the video, got %v / %v", outcome, err)
	}
}

func TestProcessVideoCanceledContextIsUnexpected(t *testing.T) {
	h := newHarness(t)
	h.extractor.extractErr = context.Canceled

	_, err := h.run(t, command(1))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation (shutdown) must come back as an error so the consumer requeues the message; got %v", err)
	}
}

func TestOutcomeString(t *testing.T) {
	want := map[app.Outcome]string{
		app.OutcomeCompleted: "completed",
		app.OutcomeFailed:    "failed",
		app.OutcomeRetry:     "retry",
		app.OutcomeExhausted: "exhausted",
	}
	for o, s := range want {
		if o.String() != s {
			t.Errorf("%d.String() = %q, want %q", o, o.String(), s)
		}
	}
}

func TestProcessVideoUnexpectedLocalDiskErrors(t *testing.T) {
	cases := map[string]func(h *harness){
		"WORK_DIR does not exist": func(h *harness) {
			h.deps.WorkDir = filepath.Join(h.workDir, "does-not-exist")
			h.uc = app.NewProcessVideo(h.deps)
		},
		"directory vanishes after extraction": func(h *harness) { h.extractor.removeOutDir = true },
		"thumbnail not written to disk":       func(h *harness) { h.extractor.thumbNoFile = true },
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			setup(h)
			_, err := h.run(t, command(1))
			var perr *domain.ProcessingError
			if err == nil || errors.As(err, &perr) {
				t.Fatalf("a local disk problem is an unexpected error (DLQ), got %v", err)
			}
		})
	}
}
