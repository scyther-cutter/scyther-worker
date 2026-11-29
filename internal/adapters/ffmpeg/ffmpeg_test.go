package ffmpeg_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/adapters/ffmpeg"
	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/ports"
)

const sample = "../../../test/testdata/sample.mp4"
const notAVideo = "../../../test/testdata/not-a-video.mp4"

func requireFFmpeg(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg não instalado")
	}
}

func TestProbeReadsDurationAndSize(t *testing.T) {
	requireFFmpeg(t)
	info, err := ffmpeg.NewProbe().Probe(context.Background(), sample)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if info.Duration < 2900*time.Millisecond || info.Duration > 3100*time.Millisecond {
		t.Errorf("duração = %v, want ~3s", info.Duration)
	}
	if info.Width != 160 || info.Height != 120 {
		t.Errorf("tamanho = %dx%d, want 160x120", info.Width, info.Height)
	}
}

func TestProbeRejectsNonVideo(t *testing.T) {
	requireFFmpeg(t)
	_, err := ffmpeg.NewProbe().Probe(context.Background(), notAVideo)
	if !errors.Is(err, ports.ErrInvalidMedia) {
		t.Fatalf("esperava ErrInvalidMedia, veio %v", err)
	}
}

func TestExtractWritesFramesAtRequestedFPS(t *testing.T) {
	requireFFmpeg(t)
	cases := []struct {
		format domain.FrameFormat
		fps    float64
		want   int
		ext    string
	}{
		{domain.FrameJPEG, 2, 6, ".jpg"},
		{domain.FramePNG, 1, 3, ".png"},
	}
	for _, c := range cases {
		t.Run(string(c.format), func(t *testing.T) {
			out := t.TempDir()
			var progress []time.Duration

			err := ffmpeg.NewExtractor(1).Extract(context.Background(), sample, c.fps, c.format, out,
				func(d time.Duration) { progress = append(progress, d) })
			if err != nil {
				t.Fatalf("Extract: %v", err)
			}

			files, _ := filepath.Glob(filepath.Join(out, "frame_*"+c.ext))
			sort.Strings(files)
			if len(files) != c.want {
				t.Fatalf("%d frames, want %d", len(files), c.want)
			}
			if filepath.Base(files[0]) != "frame_00001"+c.ext {
				t.Errorf("primeiro frame = %s", filepath.Base(files[0]))
			}
			if len(progress) == 0 || progress[len(progress)-1] < 2*time.Second {
				t.Errorf("progresso deve chegar perto do fim do vídeo, veio %v", progress)
			}
		})
	}
}

func TestExtractFailsOnNonVideo(t *testing.T) {
	requireFFmpeg(t)
	err := ffmpeg.NewExtractor(1).Extract(context.Background(), notAVideo, 1, domain.FrameJPEG, t.TempDir(), func(time.Duration) {})
	if err == nil {
		t.Fatal("esperava erro do ffmpeg")
	}
}

func TestExtractStopsWhenContextIsCanceled(t *testing.T) {
	requireFFmpeg(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := ffmpeg.NewExtractor(1).Extract(ctx, sample, 1, domain.FrameJPEG, t.TempDir(), func(time.Duration) {})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("esperava context.Canceled, veio %v", err)
	}
}

func TestThumbnailWritesSmallJPEG(t *testing.T) {
	requireFFmpeg(t)
	dst := filepath.Join(t.TempDir(), "thumb.jpg")

	if err := ffmpeg.NewExtractor(1).Thumbnail(context.Background(), sample, dst, 300*time.Millisecond); err != nil {
		t.Fatalf("Thumbnail: %v", err)
	}

	info, err := ffmpeg.NewProbe().Probe(context.Background(), dst)
	if err == nil && info.Width != 320 {
		t.Errorf("largura da miniatura = %d, want 320", info.Width)
	}
	if st, err := os.Stat(dst); err != nil || st.Size() == 0 {
		t.Fatalf("miniatura não gerada: %v", err)
	}
}

func TestProbeRejectsAudioOnlyFile(t *testing.T) {
	requireFFmpeg(t)
	_, err := ffmpeg.NewProbe().Probe(context.Background(), "../../../test/testdata/audio-only.m4a")
	if !errors.Is(err, ports.ErrInvalidMedia) {
		t.Fatalf("arquivo só com áudio deve ser ErrInvalidMedia, veio %v", err)
	}
}

func TestProbeStopsWhenContextIsCanceled(t *testing.T) {
	requireFFmpeg(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ffmpeg.NewProbe().Probe(ctx, sample); !errors.Is(err, context.Canceled) {
		t.Fatalf("esperava context.Canceled, veio %v", err)
	}
}

func TestThumbnailFailures(t *testing.T) {
	requireFFmpeg(t)
	dst := filepath.Join(t.TempDir(), "thumb.jpg")

	if err := ffmpeg.NewExtractor(1).Thumbnail(context.Background(), notAVideo, dst, 0); err == nil {
		t.Error("miniatura de arquivo inválido deve falhar")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ffmpeg.NewExtractor(1).Thumbnail(ctx, sample, dst, 0); !errors.Is(err, context.Canceled) {
		t.Errorf("esperava context.Canceled, veio %v", err)
	}
}
