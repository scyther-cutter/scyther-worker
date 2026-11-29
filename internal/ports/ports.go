package ports

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/domain"
	"github.com/scyther-cutter/scyther-worker/internal/messaging"
)

var ErrNotFound = errors.New("objeto não encontrado")

var ErrInvalidMedia = errors.New("arquivo não é um vídeo")

type Storage interface {
	Head(ctx context.Context, key string) (sizeBytes int64, err error)
	Download(ctx context.Context, key, dstPath string) error
	UploadStream(ctx context.Context, key string, r io.Reader) (written int64, err error)
	Put(ctx context.Context, key string, r io.Reader) error
}

type Publisher interface {
	Publish(ctx context.Context, routingKey string, env messaging.Envelope) error
}

type ProgressSink interface {
	Report(ctx context.Context, videoID string, percent int) error
}

type MediaProbe interface {
	Probe(ctx context.Context, path string) (domain.MediaInfo, error)
}

type FrameExtractor interface {
	Extract(ctx context.Context, src string, fps float64, format domain.FrameFormat, outDir string,
		onProgress func(outTime time.Duration)) error
	Thumbnail(ctx context.Context, src, dst string, at time.Duration) error
}
