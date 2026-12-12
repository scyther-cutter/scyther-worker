package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
	"github.com/scyther-cutter/scyther-worker/internal/ports"
)

type Outcome int

const (
	OutcomeCompleted Outcome = iota
	OutcomeFailed
	OutcomeRetry
	OutcomeExhausted
)

func (o Outcome) String() string {
	return [...]string{"completed", "failed", "retry", "exhausted"}[o]
}

var ErrPublish = errors.New("falha ao publicar evento")

type Deps struct {
	Storage   ports.Storage
	Publisher ports.Publisher
	Progress  ports.ProgressSink
	Probe     ports.MediaProbe
	Extractor ports.FrameExtractor
	Limits    domain.Limits
	WorkDir   string
	Events    messaging.Factory
	Logger    *slog.Logger
}

type ProcessVideo struct {
	deps Deps
}

func NewProcessVideo(deps Deps) *ProcessVideo {
	return &ProcessVideo{deps: deps}
}

func (uc *ProcessVideo) Execute(ctx context.Context, cmd domain.ProcessCommand) (Outcome, error) {
	log := uc.deps.Logger.With("videoId", cmd.VideoID, "messageId", cmd.MessageID, "attempt", cmd.Attempt)

	if err := uc.publish(ctx, uc.deps.Events.ProcessingStarted(cmd)); err != nil {
		return 0, err
	}

	// Diretório único: o mesmo vídeo pode chegar duas vezes ao mesmo pod.
	dir, err := os.MkdirTemp(uc.deps.WorkDir, cmd.VideoID+"-")
	if err != nil {
		return 0, fmt.Errorf("criando diretório de trabalho: %w", err)
	}
	defer os.RemoveAll(dir)

	result, err := uc.process(ctx, cmd, dir)
	if err != nil {
		return uc.handleFailure(ctx, log, cmd, err)
	}

	if err := uc.publish(ctx, uc.deps.Events.Completed(cmd, result)); err != nil {
		return 0, err
	}
	log.Info("vídeo processado", "frames", result.FrameCount, "zipSizeBytes", result.ZipSizeBytes)
	return OutcomeCompleted, nil
}

func (uc *ProcessVideo) handleFailure(ctx context.Context, log *slog.Logger, cmd domain.ProcessCommand, err error) (Outcome, error) {
	var perr *domain.ProcessingError
	isKnown := errors.As(err, &perr)
	isCanceled := ctx.Err() != nil || errors.Is(err, context.Canceled)
	if isCanceled || !isKnown {
		return 0, err
	}

	if perr.Retryable() && !domain.IsLastAttempt(cmd.Attempt) {
		log.Warn("falha recuperável, vai para nova tentativa", "code", perr.Code, "err", perr)
		return OutcomeRetry, nil
	}

	log.Warn("falha definitiva", "code", perr.Code, "err", perr)
	if err := uc.publish(ctx, uc.deps.Events.Failed(cmd, perr)); err != nil {
		return 0, err
	}
	if perr.Retryable() {
		return OutcomeExhausted, nil
	}
	return OutcomeFailed, nil
}

func (uc *ProcessVideo) process(ctx context.Context, cmd domain.ProcessCommand, dir string) (domain.Result, error) {
	stepCtx, span := tracer.Start(ctx, "baixar e validar vídeo")
	src, info, err := uc.fetchSource(stepCtx, cmd, dir)
	endSpan(span, err)
	if err != nil {
		return domain.Result{}, err
	}

	stepCtx, span = tracer.Start(ctx, "extrair frames")
	frames, err := uc.extractFrames(stepCtx, cmd, src, dir, info)
	endSpan(span, err)
	if err != nil {
		return domain.Result{}, err
	}

	stepCtx, span = tracer.Start(ctx, "gerar miniatura")
	err = uc.uploadThumbnail(stepCtx, cmd, src, filepath.Join(dir, "thumb.jpg"), info.Duration/10)
	endSpan(span, err)
	if err != nil {
		return domain.Result{}, err
	}

	stepCtx, span = tracer.Start(ctx, "enviar zip")
	zipSize, err := uploadZip(stepCtx, uc.deps.Storage, cmd.ZipKey(), frames)
	span.SetAttributes(attribute.Int("video.frame_count", len(frames)), attribute.Int64("video.zip_size_bytes", zipSize))
	endSpan(span, err)
	if err != nil {
		return domain.Result{}, domain.NewProcessingError(domain.CodeStorage, err)
	}

	uc.report(ctx, cmd.VideoID, 100)

	return domain.Result{
		FrameCount:   len(frames),
		ZipKey:       cmd.ZipKey(),
		ZipSizeBytes: zipSize,
		ThumbnailKey: cmd.ThumbnailKey(),
		Duration:     info.Duration,
	}, nil
}

var tracer = otel.Tracer("github.com/scyther-cutter/scyther-worker/internal/app")

func endSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

func (uc *ProcessVideo) fetchSource(ctx context.Context, cmd domain.ProcessCommand, dir string) (string, domain.MediaInfo, error) {
	size, err := uc.deps.Storage.Head(ctx, cmd.SourceKey)
	if err != nil {
		return "", domain.MediaInfo{}, storageError(err)
	}
	if err := uc.deps.Limits.CheckSize(size); err != nil {
		return "", domain.MediaInfo{}, err
	}

	src := filepath.Join(dir, "source")
	if err := uc.deps.Storage.Download(ctx, cmd.SourceKey, src); err != nil {
		return "", domain.MediaInfo{}, storageError(err)
	}

	info, err := uc.deps.Probe.Probe(ctx, src)
	if errors.Is(err, ports.ErrInvalidMedia) {
		return "", domain.MediaInfo{}, domain.NewProcessingError(domain.CodeInvalidMedia, err)
	}
	if err != nil {
		return "", domain.MediaInfo{}, fmt.Errorf("ffprobe: %w", err)
	}
	if err := uc.deps.Limits.CheckDuration(info.Duration); err != nil {
		return "", domain.MediaInfo{}, err
	}
	return src, info, nil
}

func (uc *ProcessVideo) extractFrames(ctx context.Context, cmd domain.ProcessCommand, src, dir string, info domain.MediaInfo) ([]string, error) {
	onProgress := func(outTime time.Duration) {
		uc.report(ctx, cmd.VideoID, domain.ProgressPercent(outTime, info.Duration))
	}
	if err := uc.deps.Extractor.Extract(ctx, src, cmd.FPS, cmd.FrameFormat, dir, onProgress); err != nil {
		return nil, domain.NewProcessingError(domain.CodeFFmpeg, err)
	}

	frames, err := listFrames(dir)
	if err != nil {
		return nil, err
	}
	if len(frames) == 0 {
		return nil, domain.NewProcessingError(domain.CodeInvalidMedia, errors.New("nenhum frame extraído"))
	}
	return frames, nil
}

func (uc *ProcessVideo) uploadThumbnail(ctx context.Context, cmd domain.ProcessCommand, src, dst string, at time.Duration) error {
	if err := uc.deps.Extractor.Thumbnail(ctx, src, dst, at); err != nil {
		return domain.NewProcessingError(domain.CodeFFmpeg, fmt.Errorf("miniatura: %w", err))
	}
	f, err := os.Open(dst)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := uc.deps.Storage.Put(ctx, cmd.ThumbnailKey(), f); err != nil {
		return domain.NewProcessingError(domain.CodeStorage, err)
	}
	return nil
}

func (uc *ProcessVideo) publish(ctx context.Context, env messaging.Envelope) error {
	if err := uc.deps.Publisher.Publish(ctx, env.Type, env); err != nil {
		return fmt.Errorf("%w %s: %w", ErrPublish, env.Type, err)
	}
	return nil
}

func (uc *ProcessVideo) report(ctx context.Context, videoID string, pct int) {
	if err := uc.deps.Progress.Report(ctx, videoID, pct); err != nil {
		uc.deps.Logger.Debug("falha ao publicar progresso", "videoId", videoID, "err", err)
	}
}

func storageError(err error) error {
	if errors.Is(err, ports.ErrNotFound) {
		return domain.NewProcessingError(domain.CodeSourceNotFound, err)
	}
	return domain.NewProcessingError(domain.CodeStorage, err)
}

func listFrames(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "frame_") {
			paths = append(paths, filepath.Join(dir, e.Name()))
		}
	}
	sort.Strings(paths)
	return paths, nil
}
