package domain

import (
	"errors"
	"fmt"
	"time"
)

const MaxAttempts = 3

type Limits struct {
	MaxSizeBytes int64
	MaxDuration  time.Duration
}

func (l Limits) CheckSize(sizeBytes int64) error {
	if sizeBytes > l.MaxSizeBytes {
		return NewProcessingError(CodeTooLarge,
			fmt.Errorf("%d bytes, maximum %d", sizeBytes, l.MaxSizeBytes))
	}
	return nil
}

func (l Limits) CheckDuration(d time.Duration) error {
	if d <= 0 {
		return NewProcessingError(CodeInvalidMedia, errors.New("non-positive duration"))
	}
	if d > l.MaxDuration {
		return NewProcessingError(CodeTooLong, fmt.Errorf("%s, maximum %s", d, l.MaxDuration))
	}
	return nil
}

func IsLastAttempt(attempt int) bool {
	return attempt >= MaxAttempts
}

// Capped at 99: 100 is only sent after the zip upload.
func ProgressPercent(outTime, total time.Duration) int {
	if total <= 0 || outTime <= 0 {
		return 0
	}
	pct := int(outTime * 100 / total)
	return min(pct, 99)
}
