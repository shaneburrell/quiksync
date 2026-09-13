package transfer

import (
	"context"
	"testing"
	"time"
)

func TestLimiterDisabled(t *testing.T) {
	l := NewLimiter(0)
	start := time.Now()
	if err := l.Wait(context.Background(), 1<<20); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 50*time.Millisecond {
		t.Fatal("disabled limiter should not sleep")
	}
}

func TestLimiterCancel(t *testing.T) {
	l := NewLimiter(1) // 1 byte/s so Wait must sleep
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- l.Wait(ctx, 1<<20)
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancelled Wait should return an error")
		}
		if err != context.Canceled {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not return after cancel (timer drain/deadlock?)")
	}
}

func TestLimiterEnforcesRate(t *testing.T) {
	const rate = 100_000 // 100 KB/s, burst = rate
	l := NewLimiter(rate)
	start := time.Now()
	// Request 2.5x burst so at least ~1.5x rate must refill (~1.5s).
	if err := l.Wait(context.Background(), 250_000); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	min := 1200 * time.Millisecond
	if elapsed < min {
		t.Fatalf("elapsed %v too fast, want >= %v", elapsed, min)
	}
}
