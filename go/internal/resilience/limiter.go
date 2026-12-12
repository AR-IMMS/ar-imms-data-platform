package resilience

import (
	"context"

	"golang.org/x/time/rate"
)

// Limiter enforces per-source request rate limits and bounded concurrency.
type Limiter struct {
	rl  *rate.Limiter
	sem chan struct{}
}

// NewLimiter creates a Limiter with rps token-bucket rate and maxConcurrency semaphore.
func NewLimiter(rps float64, maxConcurrency int) *Limiter {
	var rl *rate.Limiter
	if rps > 0 {
		burst := int(rps)
		if burst < 1 {
			burst = 1
		}
		rl = rate.NewLimiter(rate.Limit(rps), burst)
	}
	var sem chan struct{}
	if maxConcurrency > 0 {
		sem = make(chan struct{}, maxConcurrency)
	}
	return &Limiter{rl: rl, sem: sem}
}

// Acquire blocks until both concurrency slot and rate token are available or ctx cancels.
func (l *Limiter) Acquire(ctx context.Context) (func(), error) {
	if l == nil {
		return func() {}, nil
	}
	if l.sem != nil {
		select {
		case l.sem <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if l.rl != nil {
		if err := l.rl.Wait(ctx); err != nil {
			if l.sem != nil {
				<-l.sem
			}
			return nil, err
		}
	}
	return func() {
		if l.sem != nil {
			<-l.sem
		}
	}, nil
}
