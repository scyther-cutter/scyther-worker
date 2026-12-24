package domain_test

import (
	"errors"
	"testing"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/domain"
)

func sampleCommand() domain.ProcessCommand {
	return domain.ProcessCommand{
		VideoID:          "3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01",
		UserID:           "7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d",
		UserEmail:        "lucas@example.com",
		SourceKey:        "uploads/7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01/source",
		FPS:              1,
		FrameFormat:      domain.FrameJPEG,
		OriginalFilename: "aula1.mp4",
		Attempt:          1,
	}
}

func TestOutputKeysWithoutExecution(t *testing.T) {
	cmd := sampleCommand()

	wantZip := "outputs/7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01/frames.zip"
	wantThumb := "outputs/7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01/thumb.jpg"

	if got := cmd.ZipKey(); got != wantZip {
		t.Errorf("ZipKey() = %q, want %q", got, wantZip)
	}
	if got := cmd.ThumbnailKey(); got != wantThumb {
		t.Errorf("ThumbnailKey() = %q, want %q", got, wantThumb)
	}
}

func TestOutputKeysAreSeparatePerExecution(t *testing.T) {
	cmd := sampleCommand()
	execution := 2
	cmd.Execution = &execution

	wantZip := "outputs/7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01/2/frames.zip"
	wantThumb := "outputs/7a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/3f6c1e2a-8b4d-4c1f-9a7e-2d5b6c8e9f01/2/thumb.jpg"

	if got := cmd.ZipKey(); got != wantZip {
		t.Errorf("ZipKey() = %q, want %q", got, wantZip)
	}
	if got := cmd.ThumbnailKey(); got != wantThumb {
		t.Errorf("ThumbnailKey() = %q, want %q", got, wantThumb)
	}
}

func TestFrameFormatExtension(t *testing.T) {
	cases := []struct {
		format domain.FrameFormat
		want   string
	}{
		{domain.FramePNG, "png"},
		{domain.FrameJPEG, "jpg"},
	}
	for _, c := range cases {
		if got := c.format.Extension(); got != c.want {
			t.Errorf("%s.Extension() = %q, want %q", c.format, got, c.want)
		}
	}
}

func TestFrameFormatValid(t *testing.T) {
	if !domain.FramePNG.Valid() || !domain.FrameJPEG.Valid() {
		t.Fatal("PNG e JPEG devem ser válidos")
	}
	if domain.FrameFormat("GIF").Valid() {
		t.Fatal("GIF não deve ser válido")
	}
}

func TestLimitsCheckSize(t *testing.T) {
	limits := domain.Limits{MaxSizeBytes: 100}

	if err := limits.CheckSize(100); err != nil {
		t.Fatalf("tamanho no limite deve passar, veio %v", err)
	}

	err := limits.CheckSize(101)
	assertCode(t, err, domain.CodeTooLarge)
}

func TestLimitsCheckDuration(t *testing.T) {
	limits := domain.Limits{MaxDuration: 30 * time.Minute}

	if err := limits.CheckDuration(30 * time.Minute); err != nil {
		t.Fatalf("duração no limite deve passar, veio %v", err)
	}

	assertCode(t, limits.CheckDuration(30*time.Minute+time.Second), domain.CodeTooLong)
	assertCode(t, limits.CheckDuration(0), domain.CodeInvalidMedia)
}

func TestLimitsIsLastAttempt(t *testing.T) {
	cases := map[int]bool{1: false, 2: false, 3: true, 4: true}
	for attempt, want := range cases {
		if got := domain.IsLastAttempt(attempt); got != want {
			t.Errorf("IsLastAttempt(%d) = %v, want %v", attempt, got, want)
		}
	}
}

func TestRetryableCodes(t *testing.T) {
	cases := map[domain.ErrorCode]bool{
		domain.CodeInvalidMedia:   false,
		domain.CodeTooLong:        false,
		domain.CodeTooLarge:       false,
		domain.CodeSourceNotFound: false,
		domain.CodeFFmpeg:         true,
		domain.CodeStorage:        true,
	}
	for code, want := range cases {
		err := domain.NewProcessingError(code, errors.New("causa"))
		if err.Retryable() != want {
			t.Errorf("%s.Retryable() = %v, want %v", code, err.Retryable(), want)
		}
		if err.UserMessage() == "" {
			t.Errorf("%s precisa de mensagem amigável", code)
		}
	}
}

func TestProcessingErrorWrapsCause(t *testing.T) {
	cause := errors.New("timeout no S3")
	err := domain.NewProcessingError(domain.CodeStorage, cause)

	if !errors.Is(err, cause) {
		t.Fatal("ProcessingError deve embrulhar a causa original")
	}

	var pe *domain.ProcessingError
	if !errors.As(error(err), &pe) || pe.Code != domain.CodeStorage {
		t.Fatal("errors.As deve encontrar o ProcessingError")
	}
}

func TestProgressPercent(t *testing.T) {
	total := 100 * time.Second
	cases := []struct {
		outTime time.Duration
		want    int
	}{
		{0, 0},
		{50 * time.Second, 50},
		{50*time.Second + 900*time.Millisecond, 50},
		{100 * time.Second, 99},
		{150 * time.Second, 99},
		{-time.Second, 0},
	}
	for _, c := range cases {
		if got := domain.ProgressPercent(c.outTime, total); got != c.want {
			t.Errorf("ProgressPercent(%v) = %d, want %d", c.outTime, got, c.want)
		}
	}

	if got := domain.ProgressPercent(time.Second, 0); got != 0 {
		t.Errorf("duração total zero deve dar 0, veio %d", got)
	}
}

func assertCode(t *testing.T, err error, want domain.ErrorCode) {
	t.Helper()
	var pe *domain.ProcessingError
	if !errors.As(err, &pe) {
		t.Fatalf("esperava ProcessingError %s, veio %v", want, err)
	}
	if pe.Code != want {
		t.Fatalf("código = %s, want %s", pe.Code, want)
	}
}

func TestProcessingErrorMessage(t *testing.T) {
	if got := domain.NewProcessingError(domain.CodeTooLong, nil).Error(); got != "TOO_LONG" {
		t.Errorf("sem causa = %q, want TOO_LONG", got)
	}
	if got := domain.NewProcessingError(domain.CodeStorage, errors.New("timeout")).Error(); got != "STORAGE_ERROR: timeout" {
		t.Errorf("com causa = %q", got)
	}
}
