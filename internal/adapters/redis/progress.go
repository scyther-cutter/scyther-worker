package redis

import (
	"context"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/scyther-cutter/scyther-worker/internal/messaging"
)

type ProgressSink struct {
	client *goredis.Client
	ttl    time.Duration
	Now    func() time.Time

	mu       sync.Mutex
	lastSent map[string]time.Time
}

func NewProgressSink(client *goredis.Client, ttl time.Duration) *ProgressSink {
	return &ProgressSink{client: client, ttl: ttl, Now: time.Now, lastSent: map[string]time.Time{}}
}

func (s *ProgressSink) Report(ctx context.Context, videoID string, percent int) error {
	now := s.Now()
	if !s.shouldSend(videoID, percent, now) {
		return nil
	}

	key := "video:" + videoID + ":progress"
	msg := messaging.Progress(videoID, percent, now)

	_, err := s.client.Pipelined(ctx, func(p goredis.Pipeliner) error {
		p.Set(ctx, key, msg, s.ttl)
		p.Publish(ctx, key, msg)
		return nil
	})
	return err
}

func (s *ProgressSink) shouldSend(videoID string, percent int, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if percent >= 100 {
		delete(s.lastSent, videoID)
		return true
	}
	if last, ok := s.lastSent[videoID]; ok && now.Sub(last) < time.Second {
		return false
	}
	s.lastSent[videoID] = now
	return true
}
