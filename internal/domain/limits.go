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
			fmt.Errorf("%d bytes, máximo %d", sizeBytes, l.MaxSizeBytes))
	}
	return nil
}

func (l Limits) CheckDuration(d time.Duration) error {
	if d <= 0 {
		return NewProcessingError(CodeInvalidMedia, errors.New("duração não positiva"))
	}
	if d > l.MaxDuration {
		return NewProcessingError(CodeTooLong, fmt.Errorf("%s, máximo %s", d, l.MaxDuration))
	}
	return nil
}

func IsLastAttempt(attempt int) bool {
	return attempt >= MaxAttempts
}

// Limitado a 99: o 100 só sai depois do upload do zip.
func ProgressPercent(outTime, total time.Duration) int {
	if total <= 0 || outTime <= 0 {
		return 0
	}
	pct := int(outTime * 100 / total)
	return min(pct, 99)
}
