package ffmpeg

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/ports"
)

const sample = "../../../test/testdata/sample.mp4"

func TestMissingBinaryIsNotInvalidMedia(t *testing.T) {
	ctx := context.Background()

	_, err := (&Probe{bin: "missing-ffprobe"}).Probe(ctx, sample)
	if !errors.Is(err, exec.ErrNotFound) {
		t.Errorf("Probe: expected exec.ErrNotFound, got %v", err)
	}

	ex := &Extractor{bin: "missing-ffmpeg", threads: 1}
	if err := ex.Extract(ctx, sample, 1, domain.FrameJPEG, t.TempDir(), func(time.Duration) {}); !errors.Is(err, exec.ErrNotFound) {
		t.Errorf("Extract: expected exec.ErrNotFound, got %v", err)
	}
	if err := ex.Thumbnail(ctx, sample, filepath.Join(t.TempDir(), "t.jpg"), 0); !errors.Is(err, exec.ErrNotFound) {
		t.Errorf("Thumbnail: expected exec.ErrNotFound, got %v", err)
	}
}

func TestProbeRejectsOutputThatIsNotJSON(t *testing.T) {
	// "echo" exits successfully and prints its arguments: it mimics an ffprobe with unexpected output.
	_, err := (&Probe{bin: "echo"}).Probe(context.Background(), sample)
	if err == nil || errors.Is(err, ports.ErrInvalidMedia) {
		t.Fatalf("non-JSON output is an unexpected error, got %v", err)
	}
}

func TestReadProgressIgnoresOtherLinesAndNA(t *testing.T) {
	input := "frame=10\nout_time_us=N/A\nout_time_us=1500000\nprogress=continue\nout_time_us=3000000\n"
	var got []time.Duration

	readProgress(strings.NewReader(input), func(d time.Duration) { got = append(got, d) })

	if len(got) != 2 || got[0] != 1500*time.Millisecond || got[1] != 3*time.Second {
		t.Fatalf("progress read = %v, want [1.5s 3s]", got)
	}
}
