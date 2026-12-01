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

	cooldownMu          sync.Mutex
	currentRPS          float64
	cooldownTriggeredAt time.Time
	cooldownUntil       time.Time
	needProbe           bool
	probeActive         bool
	probeDone           chan struct{}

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
		currentRPS:   rps,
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

func (p *Pacer) SoftCooldown() time.Duration {
	return p.softCooldown
}

// StepDownRate lowers the limiter's RPS to targetRPS if currently running faster.
// It is a no-op when the pacer is unlimited (rps <= 0, e.g. unit tests) or already <= targetRPS.
func (p *Pacer) StepDownRate(targetRPS float64) bool {
	if targetRPS <= 0 {
		return false
	}
	p.cooldownMu.Lock()
	defer p.cooldownMu.Unlock()
	if p.currentRPS <= 0 || p.currentRPS <= targetRPS {
		return false
	}
	p.currentRPS = targetRPS
	p.limiter.SetLimit(rate.Limit(targetRPS))
	return true
}

// CurrentRPS returns the pacer's active requests-per-second limit (0 = unlimited).
func (p *Pacer) CurrentRPS() float64 {
	p.cooldownMu.Lock()
	defer p.cooldownMu.Unlock()
	return p.currentRPS
}

// TriggerCooldown pushes back the shared cooldown gate so all workers pause together.
func (p *Pacer) TriggerCooldown(d time.Duration) {
	if d <= 0 {
		return
	}
	now := time.Now()
	until := now.Add(d)
	p.cooldownMu.Lock()
	if until.After(p.cooldownUntil) {
		p.cooldownTriggeredAt = now
		p.cooldownUntil = until
	}
	p.cooldownMu.Unlock()
}

// TriggerSoftCooldown coordinates soft-throttle recovery across concurrent workers:
//   - If attemptStart predates an already-active cooldown wave, it coalesces without
//     extending the cooldown and returns wasInFlight=true so the caller does not burn retries.
//   - If a half-open probe fails, it advances cooldown by probeStep (keeping recovery short)
//     and wakes waiters to re-sleep until the new cooldownUntil.
//   - On a fresh throttle wave, it pauses all workers for initialDelay and arms single-probe
//     half-open recovery on expiry.
func (p *Pacer) TriggerSoftCooldown(attemptStart time.Time, initialDelay, probeStep time.Duration) (delay time.Duration, wasInFlight bool) {
	if p.softCooldown > 0 && p.softCooldown < time.Second {
		// Preserve millisecond delays in unit tests using fastPacer().
		initialDelay = p.softCooldown
		probeStep = p.softCooldown
	}
	if initialDelay <= 0 {
		initialDelay = 35 * time.Second
	}
	if probeStep <= 0 {
		probeStep = 15 * time.Second
	}

	now := time.Now()
	p.cooldownMu.Lock()
	defer p.cooldownMu.Unlock()

	if !p.cooldownTriggeredAt.IsZero() && attemptStart.Before(p.cooldownTriggeredAt) && now.Before(p.cooldownUntil) {
		return time.Until(p.cooldownUntil), true
	}

	d := initialDelay
	if p.probeActive {
		d = probeStep
		p.probeActive = false
		if p.probeDone != nil {
			close(p.probeDone)
			p.probeDone = nil
		}
	}
	if tenth := int(d / 10); tenth > 0 {
		d += time.Duration(p.randIntn(tenth))
	}

	p.cooldownTriggeredAt = now
	p.cooldownUntil = now.Add(d)
	p.needProbe = true
	return d, false
}

// ReleaseProbe finishes a half-open probe acquired via WaitProbe.
// When succeeded is true, all waiting workers are immediately released.
// When succeeded is false (e.g. non-rate-limit error/cancel), another worker may probe.
func (p *Pacer) ReleaseProbe(succeeded bool) {
	p.cooldownMu.Lock()
	if p.probeActive {
		p.probeActive = false
		if succeeded {
			p.needProbe = false
		}
		if p.probeDone != nil {
			close(p.probeDone)
			p.probeDone = nil
		}
	} else if succeeded && p.needProbe {
		p.needProbe = false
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

// Wait pauses for any active cooldown, rate-limit token, and jitter.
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
	return p.waitTokenAndJitter(ctx)
}

// WaitProbe pauses for any active cooldown and enforces single-worker half-open probing
// after a TriggerSoftCooldown wave. Callers that receive isProbe=true MUST call either
// ReleaseProbe(true/false) or TriggerSoftCooldown(...) when their request finishes.
func (p *Pacer) WaitProbe(ctx context.Context) (isProbe bool, err error) {
	for {
		p.cooldownMu.Lock()
		now := time.Now()
		if !p.cooldownUntil.IsZero() && now.Before(p.cooldownUntil) {
			rem := time.Until(p.cooldownUntil)
			p.cooldownMu.Unlock()
			if err := sleepContext(ctx, rem); err != nil {
				return false, err
			}
			continue
		}
		if p.needProbe {
			if !p.probeActive {
				p.probeActive = true
				p.probeDone = make(chan struct{})
				p.cooldownMu.Unlock()
				if err := p.waitTokenAndJitter(ctx); err != nil {
					p.ReleaseProbe(false)
					return false, err
				}
				return true, nil
			}
			ch := p.probeDone
			p.cooldownMu.Unlock()
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-ch:
				continue
			}
		}
		p.cooldownMu.Unlock()

		if err := p.waitTokenAndJitter(ctx); err != nil {
			return false, err
		}

		// Re-check after waiting on the rate limiter so workers queued in limiter.Wait
		// do not dispatch into a cooldown wave triggered while they were waiting.
		p.cooldownMu.Lock()
		blocked := (!p.cooldownUntil.IsZero() && time.Now().Before(p.cooldownUntil)) || p.needProbe
		p.cooldownMu.Unlock()
		if blocked {
			continue
		}
		return false, nil
	}
}

func (p *Pacer) waitTokenAndJitter(ctx context.Context) error {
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
