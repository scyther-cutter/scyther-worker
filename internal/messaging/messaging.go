package messaging

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/domain"
)

const (
	TypeProcess           = "cmd.video.process"
	TypeProcessingStarted = "evt.video.processing-started"
	TypeCompleted         = "evt.video.completed"
	TypeFailed            = "evt.video.failed"
)

var ErrInvalidMessage = errors.New("mensagem inválida")

type Envelope struct {
	MessageID     string    `json:"messageId"`
	Type          string    `json:"type"`
	Version       int       `json:"version"`
	OccurredAt    time.Time `json:"occurredAt"`
	CorrelationID string    `json:"correlationId"`
	Attempt       int       `json:"attempt"`
	Payload       any       `json:"payload"`
}

type processPayload struct {
	VideoID          string  `json:"videoId"`
	Execution        *int    `json:"execution,omitempty"`
	UserID           string  `json:"userId"`
	UserEmail        string  `json:"userEmail"`
	SourceKey        string  `json:"sourceKey"`
	FPS              float64 `json:"fps"`
	FrameFormat      string  `json:"frameFormat"`
	OriginalFilename string  `json:"originalFilename"`
}

type startedPayload struct {
	VideoID   string `json:"videoId"`
	Execution *int   `json:"execution,omitempty"`
	UserID    string `json:"userId"`
}

type completedPayload struct {
	VideoID          string  `json:"videoId"`
	Execution        *int    `json:"execution,omitempty"`
	UserID           string  `json:"userId"`
	UserEmail        string  `json:"userEmail"`
	OriginalFilename string  `json:"originalFilename"`
	FrameCount       int     `json:"frameCount"`
	ZipKey           string  `json:"zipKey"`
	ZipSizeBytes     int64   `json:"zipSizeBytes"`
	ThumbnailKey     string  `json:"thumbnailKey"`
	DurationSeconds  float64 `json:"durationSeconds"`
}

type failedPayload struct {
	VideoID          string `json:"videoId"`
	Execution        *int   `json:"execution,omitempty"`
	UserID           string `json:"userId"`
	UserEmail        string `json:"userEmail"`
	OriginalFilename string `json:"originalFilename"`
	ErrorCode        string `json:"errorCode"`
	ErrorMessage     string `json:"errorMessage"`
}

type progressMessage struct {
	Version   int       `json:"version"`
	VideoID   string    `json:"videoId"`
	Percent   int       `json:"percent"`
	UpdatedAt time.Time `json:"updatedAt"`
}

func DecodeCommand(body []byte) (domain.ProcessCommand, error) {
	var env struct {
		MessageID string         `json:"messageId"`
		Type      string         `json:"type"`
		Version   int            `json:"version"`
		Attempt   int            `json:"attempt"`
		Payload   processPayload `json:"payload"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return domain.ProcessCommand{}, fmt.Errorf("%w: %v", ErrInvalidMessage, err)
	}

	p := env.Payload
	cmd := domain.ProcessCommand{
		VideoID:          p.VideoID,
		Execution:        p.Execution,
		UserID:           p.UserID,
		UserEmail:        p.UserEmail,
		SourceKey:        p.SourceKey,
		FPS:              p.FPS,
		FrameFormat:      domain.FrameFormat(p.FrameFormat),
		OriginalFilename: p.OriginalFilename,
		Attempt:          env.Attempt,
		MessageID:        env.MessageID,
	}

	switch {
	case env.Type != TypeProcess:
		return cmd, fmt.Errorf("%w: type %q", ErrInvalidMessage, env.Type)
	case env.Version != 1:
		return cmd, fmt.Errorf("%w: version %d", ErrInvalidMessage, env.Version)
	case env.Attempt < 1 || env.Attempt > domain.MaxAttempts:
		return cmd, fmt.Errorf("%w: attempt %d", ErrInvalidMessage, env.Attempt)
	case p.VideoID == "" || p.UserID == "" || p.UserEmail == "" || p.SourceKey == "" || p.OriginalFilename == "":
		return cmd, fmt.Errorf("%w: campo obrigatório ausente", ErrInvalidMessage)
	case p.Execution != nil && *p.Execution < 0:
		return cmd, fmt.Errorf("%w: execution %d", ErrInvalidMessage, *p.Execution)
	case p.FPS < 0.1 || p.FPS > 5:
		return cmd, fmt.Errorf("%w: fps %v", ErrInvalidMessage, p.FPS)
	case !cmd.FrameFormat.Valid():
		return cmd, fmt.Errorf("%w: frameFormat %q", ErrInvalidMessage, p.FrameFormat)
	}
	return cmd, nil
}

type Factory struct {
	NewID func() string
	Now   func() time.Time
}

func (f Factory) envelope(typ string, cmd domain.ProcessCommand, payload any) Envelope {
	return Envelope{
		MessageID:     f.NewID(),
		Type:          typ,
		Version:       1,
		OccurredAt:    f.Now().UTC(),
		CorrelationID: cmd.VideoID,
		Attempt:       cmd.Attempt,
		Payload:       payload,
	}
}

func (f Factory) ProcessingStarted(cmd domain.ProcessCommand) Envelope {
	return f.envelope(TypeProcessingStarted, cmd, startedPayload{VideoID: cmd.VideoID, Execution: cmd.Execution, UserID: cmd.UserID})
}

func (f Factory) Completed(cmd domain.ProcessCommand, r domain.Result) Envelope {
	return f.envelope(TypeCompleted, cmd, completedPayload{
		VideoID:          cmd.VideoID,
		Execution:        cmd.Execution,
		UserID:           cmd.UserID,
		UserEmail:        cmd.UserEmail,
		OriginalFilename: cmd.OriginalFilename,
		FrameCount:       r.FrameCount,
		ZipKey:           r.ZipKey,
		ZipSizeBytes:     r.ZipSizeBytes,
		ThumbnailKey:     r.ThumbnailKey,
		DurationSeconds:  r.Duration.Seconds(),
	})
}

func (f Factory) Failed(cmd domain.ProcessCommand, perr *domain.ProcessingError) Envelope {
	return f.envelope(TypeFailed, cmd, failedPayload{
		VideoID:          cmd.VideoID,
		Execution:        cmd.Execution,
		UserID:           cmd.UserID,
		UserEmail:        cmd.UserEmail,
		OriginalFilename: cmd.OriginalFilename,
		ErrorCode:        string(perr.Code),
		ErrorMessage:     perr.UserMessage(),
	})
}

func (f Factory) NextAttempt(cmd domain.ProcessCommand) Envelope {
	next := cmd
	next.Attempt++
	return f.envelope(TypeProcess, next, processPayload{
		VideoID:          cmd.VideoID,
		Execution:        cmd.Execution,
		UserID:           cmd.UserID,
		UserEmail:        cmd.UserEmail,
		SourceKey:        cmd.SourceKey,
		FPS:              cmd.FPS,
		FrameFormat:      string(cmd.FrameFormat),
		OriginalFilename: cmd.OriginalFilename,
	})
}

func (e Envelope) JSON() []byte {
	b, err := json.Marshal(e)
	if err != nil {
		panic(fmt.Sprintf("envelope %s não serializável: %v", e.Type, err))
	}
	return b
}

func Progress(videoID string, percent int, now time.Time) []byte {
	b, _ := json.Marshal(progressMessage{Version: 1, VideoID: videoID, Percent: percent, UpdatedAt: now.UTC()})
	return b
}
