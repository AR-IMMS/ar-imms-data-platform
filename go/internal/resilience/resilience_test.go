package resilience

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetryRecoversFromTransient503AndFastFailsOn400(t *testing.T) {
	ctx := context.Background()
	pol := RetryPolicy{MaxAttempts: 4, BaseBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond}

	var attempts atomic.Int32
	err := Do(ctx, pol, func(context.Context) error {
		n := attempts.Add(1)
		if n < 3 {
			return &HTTPStatusError{StatusCode: 503, URL: "http://prom"}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected recovery after 503s, got %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}

	var badAttempts atomic.Int32
	err = Do(ctx, pol, func(context.Context) error {
		badAttempts.Add(1)
		return &HTTPStatusError{StatusCode: 400, URL: "http://prom"}
	})
	if err == nil {
		t.Fatalf("expected 400 error")
	}
	if badAttempts.Load() != 1 {
		t.Fatalf("expected fast fail on 400 with 1 attempt, got %d", badAttempts.Load())
	}
}

func TestLimiterConcurrencyBound(t *testing.T) {
	ctx := context.Background()
	lim := NewLimiter(1000, 2)

	var active, maxSeen atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, err := lim.Acquire(ctx)
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			cur := active.Add(1)
			for {
				prev := maxSeen.Load()
				if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			active.Add(-1)
			rel()
		}()
	}
	wg.Wait()
	if maxSeen.Load() > 2 {
		t.Fatalf("concurrency exceeded 2: maxSeen=%d", maxSeen.Load())
	}
}

func TestRetryRespectsContextCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := Do(ctx, RetryPolicy{MaxAttempts: 5, BaseBackoff: 100 * time.Millisecond, MaxBackoff: time.Second}, func(context.Context) error {
		return errors.New("transient")
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}
