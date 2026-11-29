package worker

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

type Pacer struct {
	limiter      *rate.Limiter
	jitterMinMS  int
	jitterMaxMS  int
	baseBackoff  time.Duration
	maxBackoff   time.Duration
	softCooldown time.Duration

	cooldownMu    sync.Mutex
	cooldownUntil time.Time

	rngMu sync.Mutex
	rng   *rand.Rand
}

func NewPacer(rps float64, jitterMinMS, jitterMaxMS int) *Pacer {
	lim := rate.NewLimiter(rate.Inf, 1)
	if rps > 0 {
		lim = rate.NewLimiter(rate.Limit(rps), 1)
	}
	if jitterMinMS < 0 {
		jitterMinMS = 0
	}
	if jitterMaxMS < jitterMinMS {
		jitterMaxMS = jitterMinMS
	}
	return &Pacer{
		limiter:      lim,
		jitterMinMS:  jitterMinMS,
		jitterMaxMS:  jitterMaxMS,
		baseBackoff:  500 * time.Millisecond,
		maxBackoff:   15 * time.Second,
		softCooldown: 22 * time.Second,
		rng:          rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (p *Pacer) SetSoftCooldown(d time.Duration) {
	if d < 0 {
		d = 0
	}
	p.softCooldown = d
}

// TriggerCooldown pushes back the shared cooldown gate so all workers pause together.
func (p *Pacer) TriggerCooldown(d time.Duration) {
	if d <= 0 {
		return
	}
	until := time.Now().Add(d)
	p.cooldownMu.Lock()
	if until.After(p.cooldownUntil) {
		p.cooldownUntil = until
	}
	p.cooldownMu.Unlock()
}

func (p *Pacer) remainingCooldown() time.Duration {
	p.cooldownMu.Lock()
	until := p.cooldownUntil
	p.cooldownMu.Unlock()
	if until.IsZero() {
		return 0
	}
	return time.Until(until)
}

func (p *Pacer) Wait(ctx context.Context) error {
	for {
		rem := p.remainingCooldown()
		if rem <= 0 {
			break
		}
		if err := sleepContext(ctx, rem); err != nil {
			return err
		}
	}
	if err := p.limiter.Wait(ctx); err != nil {
		return err
	}
	if p.jitterMaxMS <= 0 {
		return nil
	}
	ms := p.jitterMinMS
	if p.jitterMaxMS > p.jitterMinMS {
		ms += p.randIntn(p.jitterMaxMS - p.jitterMinMS + 1)
	}
	if ms <= 0 {
		return nil
	}
	return sleepContext(ctx, time.Duration(ms)*time.Millisecond)
}

func (p *Pacer) RateLimitDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := p.softCooldown
	if base <= 0 {
		base = 22 * time.Second
	}
	delay := base * time.Duration(attempt)
	capDur := 65 * time.Second
	if base < time.Second && p.maxBackoff > 0 {
		capDur = p.maxBackoff
	}
	if delay > capDur {
		delay = capDur
	}
	if tenth := int(delay / 10); tenth > 0 {
		delay += time.Duration(p.randIntn(tenth))
	}
	return delay
}

func (p *Pacer) Backoff(ctx context.Context, attempt int) error {
	if attempt < 1 {
		attempt = 1
	}
	shift := attempt - 1
	if shift > 10 {
		shift = 10
	}
	delay := p.baseBackoff * time.Duration(1<<shift)
	if delay > p.maxBackoff {
		delay = p.maxBackoff
	}
	if quarter := int(delay / 4); quarter > 0 {
		delay += time.Duration(p.randIntn(quarter))
	}
	return sleepContext(ctx, delay)
}

func (p *Pacer) randIntn(n int) int {
	p.rngMu.Lock()
	defer p.rngMu.Unlock()
	return p.rng.Intn(n)
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
