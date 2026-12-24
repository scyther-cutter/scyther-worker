package domain

import (
	"fmt"
	"time"
)

type FrameFormat string

const (
	FramePNG  FrameFormat = "PNG"
	FrameJPEG FrameFormat = "JPEG"
)

func (f FrameFormat) Valid() bool {
	return f == FramePNG || f == FrameJPEG
}

func (f FrameFormat) Extension() string {
	if f == FramePNG {
		return "png"
	}
	return "jpg"
}

type ProcessCommand struct {
	VideoID          string
	Execution        *int
	UserID           string
	UserEmail        string
	SourceKey        string
	FPS              float64
	FrameFormat      FrameFormat
	OriginalFilename string
	Attempt          int
	MessageID        string
}

func (c ProcessCommand) ZipKey() string {
	return c.outputFolder() + "/frames.zip"
}

func (c ProcessCommand) ThumbnailKey() string {
	return c.outputFolder() + "/thumb.jpg"
}

func (c ProcessCommand) outputFolder() string {
	folder := fmt.Sprintf("outputs/%s/%s", c.UserID, c.VideoID)
	if c.Execution == nil {
		return folder
	}
	return fmt.Sprintf("%s/%d", folder, *c.Execution)
}

type MediaInfo struct {
	Duration time.Duration
	Width    int
	Height   int
}

type Result struct {
	FrameCount   int
	ZipKey       string
	ZipSizeBytes int64
	ThumbnailKey string
	Duration     time.Duration
}
