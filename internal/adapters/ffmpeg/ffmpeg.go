package ffmpeg

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/ports"
)

type Probe struct {
	bin string
}

func NewProbe() *Probe { return &Probe{bin: "ffprobe"} }

func (p *Probe) Probe(ctx context.Context, path string) (domain.MediaInfo, error) {
	cmd := exec.CommandContext(ctx, p.bin, "-v", "error",
		"-select_streams", "v:0",
		"-show_entries", "stream=width,height:format=duration",
		"-of", "json", path)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()

	var exitErr *exec.ExitError
	switch {
	case ctx.Err() != nil:
		return domain.MediaInfo{}, ctx.Err()
	case errors.As(err, &exitErr):
		return domain.MediaInfo{}, fmt.Errorf("%w: %s", ports.ErrInvalidMedia, lastLine(stderr.String()))
	case err != nil:
		return domain.MediaInfo{}, err
	}

	var parsed struct {
		Streams []struct {
			Width  int `json:"width"`
			Height int `json:"height"`
		} `json:"streams"`
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		return domain.MediaInfo{}, fmt.Errorf("lendo saída do ffprobe: %w", err)
	}
	if len(parsed.Streams) == 0 {
		return domain.MediaInfo{}, fmt.Errorf("%w: sem stream de vídeo", ports.ErrInvalidMedia)
	}

	seconds, _ := strconv.ParseFloat(parsed.Format.Duration, 64)
	return domain.MediaInfo{
		Duration: time.Duration(seconds * float64(time.Second)),
		Width:    parsed.Streams[0].Width,
		Height:   parsed.Streams[0].Height,
	}, nil
}

type Extractor struct {
	bin     string
	threads int
}

func NewExtractor(threads int) *Extractor {
	return &Extractor{bin: "ffmpeg", threads: max(1, threads)}
}

func (e *Extractor) Extract(ctx context.Context, src string, fps float64, format domain.FrameFormat, outDir string, onProgress func(time.Duration)) error {
	args := []string{"-hide_banner", "-loglevel", "error", "-nostdin", "-y",
		"-threads", strconv.Itoa(e.threads),
		"-i", src,
		"-vf", "fps=" + strconv.FormatFloat(fps, 'f', -1, 64),
		"-progress", "pipe:1", "-nostats",
	}
	if format == domain.FrameJPEG {
		args = append(args, "-q:v", "2")
	}
	args = append(args, filepath.Join(outDir, "frame_%05d."+format.Extension()))

	cmd := exec.CommandContext(ctx, e.bin, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	// StdoutPipe só falha se o Stdout já estiver definido.
	stdout, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		return runError(ctx, err, "")
	}
	readProgress(stdout, onProgress)
	return runError(ctx, cmd.Wait(), stderr.String())
}

func (e *Extractor) Thumbnail(ctx context.Context, src, dst string, at time.Duration) error {
	cmd := exec.CommandContext(ctx, e.bin, "-hide_banner", "-loglevel", "error", "-nostdin", "-y",
		"-threads", strconv.Itoa(e.threads),
		"-ss", strconv.FormatFloat(at.Seconds(), 'f', 3, 64),
		"-i", src,
		"-frames:v", "1",
		"-vf", "scale=320:-2",
		"-q:v", "3",
		dst)
	out, err := cmd.CombinedOutput()
	return runError(ctx, err, string(out))
}

func runError(ctx context.Context, err error, output string) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	default:
		return fmt.Errorf("ffmpeg: %w: %s", err, lastLine(output))
	}
}

func readProgress(r io.Reader, onProgress func(time.Duration)) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		value, ok := strings.CutPrefix(scanner.Text(), "out_time_us=")
		if !ok {
			continue
		}
		if us, err := strconv.ParseInt(value, 10, 64); err == nil {
			onProgress(time.Duration(us) * time.Microsecond)
		}
	}
	// Esvazia o resto para o ffmpeg não travar se o Scanner parar antes do fim.
	_, _ = io.Copy(io.Discard, r)
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return lines[len(lines)-1]
}
