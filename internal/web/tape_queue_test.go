package web

import (
	"context"
	"sync"
	"testing"
	"time"

	"stockbit-capture/internal/worker"
)

func TestTapeQueueFIFOAndDedup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu          sync.Mutex
		order       []string
		activeCount int
		maxActive   int
		pacers      []*worker.Pacer
	)
	gate1 := make(chan struct{})
	started1 := make(chan struct{})

	sharedPacer := worker.NewPacer(100, 0, 0)
	tq := newTapeQueueWithRunner(ctx, sharedPacer, func(_ context.Context, req tapeJobRequest, p *worker.Pacer, onEvent worker.EventHandler) (int64, error) {
		mu.Lock()
		activeCount++
		if activeCount > maxActive {
			maxActive = activeCount
		}
		order = append(order, req.Key)
		pacers = append(pacers, p)
		mu.Unlock()

		if req.Ticker == "BBCA" {
			close(started1)
			<-gate1
		}
		onEvent(worker.WorkerEvent{Kind: "done", Rows: 42})

		mu.Lock()
		activeCount--
		mu.Unlock()
		return 42, nil
	})

	// Enqueue BBCA, then duplicate BBCA, then BUMI.
	st1, err := tq.Enqueue("2026-11-30", "bbca")
	if err != nil || st1.Status != "QUEUED" {
		t.Fatalf("st1 = %+v, err=%v", st1, err)
	}
	<-started1

	dup, err := tq.Enqueue("2026-11-30", "BBCA")
	if err != nil || dup.Status != "RUNNING" {
		t.Fatalf("duplicate BBCA while running should return RUNNING, got %+v (err=%v)", dup, err)
	}

	st2, err := tq.Enqueue("2026-11-30", "BUMI")
	if err != nil || st2.Status != "QUEUED" || st2.QueuePos != 1 {
		t.Fatalf("st2 should be QUEUED at pos 1, got %+v (err=%v)", st2, err)
	}
	// Duplicate queued BUMI must return same QueuePos=1 and not enqueue twice.
	dup2, err := tq.Enqueue("2026-11-30", "bumi")
	if err != nil || dup2.Status != "QUEUED" || dup2.QueuePos != 1 {
		t.Fatalf("dup queued BUMI got %+v (err=%v)", dup2, err)
	}

	close(gate1)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if tq.Status("2026-11-30", "BUMI").Status == "DONE" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if tq.Status("2026-11-30", "BBCA").Status != "DONE" || tq.Status("2026-11-30", "BUMI").Status != "DONE" {
		t.Fatalf("expected both DONE, got BBCA=%+v BUMI=%+v", tq.Status("2026-11-30", "BBCA"), tq.Status("2026-11-30", "BUMI"))
	}
	if maxActive != 1 || len(order) != 2 || order[0] != "2026-11-30|BBCA" || order[1] != "2026-11-30|BUMI" {
		t.Fatalf("expected strict FIFO [BBCA, BUMI] maxActive=1, got order=%v maxActive=%d", order, maxActive)
	}
	if pacers[0] != sharedPacer || pacers[1] != sharedPacer {
		t.Fatal("expected all FIFO jobs to share the same persistent Pacer")
	}
}
