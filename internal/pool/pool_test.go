package pool

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/png"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luis/file-processor/internal/processor"
)

func TestNewWorkerPool(t *testing.T) {
	p := NewWorkerPool(0, processor.DefaultConfig)
	if len(p.jobChan) != runtime.GOMAXPROCS(0) {
		// Note: jobChan capacity is the size
	}
	p.Shutdown()

	p2 := NewWorkerPool(2, processor.DefaultConfig)
	p2.Shutdown()
}

func TestSubmit_Success(t *testing.T) {
	p := NewWorkerPool(1, processor.DefaultConfig)
	p.SetProcessFunc(func(data []byte, cfg processor.ImageConfig, isBackfill bool, widths []int) ([]processor.ProcessedResult, error) {
		return []processor.ProcessedResult{{Data: []byte("processed"), Metadata: &processor.Metadata{}}}, nil
	})
	defer p.Shutdown()

	results, err := p.Submit(context.Background(), []byte("input"), false, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 1 || string(results[0].Data) != "processed" {
		t.Errorf("expected 'processed', got %v", results)
	}
}

func TestSubmit_Timeout(t *testing.T) {
	p := NewWorkerPool(1, processor.DefaultConfig)
	p.SetProcessFunc(func(data []byte, cfg processor.ImageConfig, isBackfill bool, widths []int) ([]processor.ProcessedResult, error) {
		time.Sleep(10 * time.Millisecond)
		return []processor.ProcessedResult{{Data: []byte("processed"), Metadata: nil}}, nil
	})
	defer p.Shutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()

	_, err := p.Submit(ctx, []byte("some data"), false, nil)
	if err != context.DeadlineExceeded {
		t.Errorf("expected context.DeadlineExceeded, got %v", err)
	}
}

// TestWorkerPool_CancelledSubmitDoesNotLeakResult guards against a
// use-after-recycle bug: if Submit unconditionally returns resChan to
// chanPool on a cancellation path, a worker that is still in flight can
// later write its result into that recycled channel, and the next caller
// to draw it from the pool receives a stale result belonging to someone
// else's request (see audit finding C2).
func TestWorkerPool_CancelledSubmitDoesNotLeakResult(t *testing.T) {
	p := NewWorkerPool(1, processor.DefaultConfig)
	unblockA := make(chan struct{})
	sentA := make(chan struct{})
	p.SetProcessFunc(func(data []byte, cfg processor.ImageConfig, isBackfill bool, widths []int) ([]processor.ProcessedResult, error) {
		if string(data) == "A" {
			<-unblockA
			close(sentA)
			return []processor.ProcessedResult{{Data: []byte("result-A")}}, nil
		}
		return []processor.ProcessedResult{{Data: []byte("result-B")}}, nil
	})
	defer p.Shutdown()

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		// Give Submit time to enqueue job A and start waiting on resChan
		// before cancelling, so it returns via the ctx.Done() branch while
		// the worker is still processing A.
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	_, err := p.Submit(ctx, []byte("A"), false, nil)
	if err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Let the worker finish processing A and write its now-orphaned result.
	close(unblockA)
	<-sentA
	time.Sleep(15 * time.Millisecond)

	results, err := p.Submit(context.Background(), []byte("B"), false, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 1 || string(results[0].Data) != "result-B" {
		t.Fatalf("expected result-B, got %v (leaked another request's result)", results)
	}
}

func TestShutdown(t *testing.T) {
	p := NewWorkerPool(2, processor.DefaultConfig)
	p.Shutdown()

	_, err := p.Submit(context.Background(), []byte("data"), false, nil)
	if err == nil || err.Error() != "worker pool is closed" {
		t.Errorf("expected 'worker pool is closed' error, got %v", err)
	}
}

func pngOfSize(t *testing.T, width, height int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewPaletted(image.Rect(0, 0, width, height), color.Palette{color.White})); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// Two large images decoded at once exceed the production container's memory and
// get it OOM-killed, but ordinary pages must keep using every worker.
func TestWorkerPool_OnlyLargeImagesAreSerialized(t *testing.T) {
	for _, tc := range []struct {
		name           string
		width, height  int
		wantConcurrent int32
	}{
		{"page", 1600, 2400, 2},
		{"large", 4000, 6000, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewWorkerPool(2, processor.DefaultConfig)
			defer p.Shutdown()

			var running, peak atomic.Int32
			p.SetProcessFunc(func([]byte, processor.ImageConfig, bool, []int) ([]processor.ProcessedResult, error) {
				if n := running.Add(1); n > peak.Load() {
					peak.Store(n)
				}
				time.Sleep(100 * time.Millisecond)
				running.Add(-1)
				return nil, nil
			})

			data := pngOfSize(t, tc.width, tc.height)
			var wg sync.WaitGroup
			for range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if _, err := p.Submit(context.Background(), data, false, nil); err != nil {
						t.Error(err)
					}
				}()
			}
			wg.Wait()

			if got := peak.Load(); got != tc.wantConcurrent {
				t.Errorf("images processed at once = %d, want %d", got, tc.wantConcurrent)
			}
		})
	}
}

// A backlog of large images must not take every worker while they wait their turn.
func TestWorkerPool_WaitingLargeImagesDoNotBlockPages(t *testing.T) {
	p := NewWorkerPool(2, processor.DefaultConfig)
	defer p.Shutdown()

	large, page := pngOfSize(t, 4000, 6000), pngOfSize(t, 10, 10)
	started, release := make(chan struct{}, 3), make(chan struct{})
	p.SetProcessFunc(func(data []byte, _ processor.ImageConfig, _ bool, _ []int) ([]processor.ProcessedResult, error) {
		if len(data) == len(large) {
			started <- struct{}{}
			<-release
		}
		return nil, nil
	})

	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.Submit(context.Background(), large, false, nil); err != nil {
				t.Error(err)
			}
		}()
	}
	<-started
	time.Sleep(100 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := p.Submit(ctx, page, false, nil); err != nil {
		t.Errorf("page was not processed while large images were waiting: %v", err)
	}

	close(release)
	wg.Wait()
}

func TestWorkerPool_CancelledLargeImageReleasesSlot(t *testing.T) {
	p := NewWorkerPool(1, processor.DefaultConfig)
	defer p.Shutdown()

	large := pngOfSize(t, 4000, 6000)
	release := make(chan struct{})
	p.SetProcessFunc(func([]byte, processor.ImageConfig, bool, []int) ([]processor.ProcessedResult, error) {
		<-release
		return nil, nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	for range 2 {
		if _, err := p.Submit(ctx, large, false, nil); err == nil {
			t.Fatal("expected the submission to be cancelled")
		}
	}

	close(release)
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := p.Submit(ctx, large, false, nil); err != nil {
		t.Errorf("large slot was not released after cancellation: %v", err)
	}
}

// A missed call leaks the caller's memory reservation; a second one panics it.
func TestWorkerPool_SubmitWithDoneRunsOnDoneOnce(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	closed := NewWorkerPool(1, processor.DefaultConfig)
	closed.Shutdown()
	open := NewWorkerPool(1, processor.DefaultConfig)
	large := pngOfSize(t, 4000, 6000)
	busy := NewWorkerPool(1, processor.DefaultConfig)
	busy.largeSlot <- struct{}{}

	for _, tc := range []struct {
		name string
		pool *WorkerPool
		ctx  context.Context
		data []byte
		f    func([]byte, processor.ImageConfig, bool, []int) ([]processor.ProcessedResult, error)
	}{
		{"processed", open, context.Background(), []byte("x"), func([]byte, processor.ImageConfig, bool, []int) ([]processor.ProcessedResult, error) {
			return nil, nil
		}},
		{"worker panic", open, context.Background(), []byte("x"), func([]byte, processor.ImageConfig, bool, []int) ([]processor.ProcessedResult, error) {
			panic("boom")
		}},
		{"already cancelled", open, cancelled, []byte("x"), nil},
		{"cancelled waiting for the large slot", busy, cancelled, large, nil},
		{"pool closed", closed, context.Background(), []byte("x"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.pool.SetProcessFunc(tc.f)
			var calls atomic.Int32
			tc.pool.SubmitWithDone(tc.ctx, tc.data, false, nil, func() { calls.Add(1) })
			time.Sleep(50 * time.Millisecond)
			if got := calls.Load(); got != 1 {
				t.Errorf("onDone ran %d times, want 1", got)
			}
		})
	}
}
