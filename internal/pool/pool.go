package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"sync"

	"github.com/luis/file-processor/internal/processor"
)

type job struct {
	ctx        context.Context
	data       []byte
	isBackfill bool
	widths     []int
	large      bool
	onDone     func()
	result     chan response
}

type response struct {
	results []processor.ProcessedResult
	err     error
}

type WorkerPool struct {
	jobChan     chan job
	processFunc func([]byte, processor.ImageConfig, bool, []int) ([]processor.ProcessedResult, error)
	cfg         processor.ImageConfig
	wg          sync.WaitGroup
	chanPool    sync.Pool
	// largeSlot serializes large images. Two decoded at once can exceed the
	// container's memory, or the /tmp space libvips spills to above 100 MB.
	largeSlot chan struct{}
	mu        sync.Mutex
	isClosed  bool
}

func NewWorkerPool(size int, cfg processor.ImageConfig) *WorkerPool {
	if size <= 0 {
		size = runtime.GOMAXPROCS(0)
	}

	p := &WorkerPool{
		jobChan:   make(chan job, size),
		cfg:       cfg,
		largeSlot: make(chan struct{}, 1),
		processFunc: func(data []byte, c processor.ImageConfig, isBackfill bool, widths []int) ([]processor.ProcessedResult, error) {
			return processor.ProcessLossy(data, c, isBackfill, widths)
		},
		chanPool: sync.Pool{
			New: func() interface{} {
				return make(chan response, 1)
			},
		},
	}

	for i := 0; i < size; i++ {
		p.wg.Add(1)
		go p.worker()
	}

	return p
}

func (p *WorkerPool) SetProcessFunc(f func([]byte, processor.ImageConfig, bool, []int) ([]processor.ProcessedResult, error)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.processFunc = f
}

func (p *WorkerPool) worker() {
	defer p.wg.Done()
	for j := range p.jobChan {
		func() {
			defer j.onDone()
			if j.large {
				defer func() { <-p.largeSlot }()
			}
			defer func() {
				if r := recover(); r != nil {
					slog.Error("worker panicked while processing image", "panic", r)
					j.result <- response{err: fmt.Errorf("worker panic: %v", r)}
				}
			}()

			select {
			case <-j.ctx.Done():
				j.result <- response{err: j.ctx.Err()}
				return
			default:
			}

			p.mu.Lock()
			f := p.processFunc
			cfg := p.cfg
			p.mu.Unlock()

			if j.large {
				// The files of earlier images can still be on the Go heap, which does
				// not know how much libvips is about to allocate next to it.
				debug.FreeOSMemory()
			}
			res, err := f(j.data, cfg, j.isBackfill, j.widths)
			j.result <- response{results: res, err: err}
		}()
	}
}

func (p *WorkerPool) Shutdown() {
	p.mu.Lock()
	if p.isClosed {
		p.mu.Unlock()
		return
	}
	p.isClosed = true
	p.mu.Unlock()

	close(p.jobChan)
	p.wg.Wait()
}

func (p *WorkerPool) Submit(ctx context.Context, data []byte, isBackfill bool, widths []int) ([]processor.ProcessedResult, error) {
	return p.SubmitWithDone(ctx, data, isBackfill, widths, func() {})
}

// SubmitWithDone is Submit for callers that account for data's memory. onDone runs
// exactly once, when no worker uses data any longer. That can be after
// SubmitWithDone returns: cancelling ctx does not interrupt a running worker.
func (p *WorkerPool) SubmitWithDone(ctx context.Context, data []byte, isBackfill bool, widths []int, onDone func()) ([]processor.ProcessedResult, error) {
	enqueued := false
	defer func() {
		if !enqueued {
			onDone()
		}
	}()

	p.mu.Lock()
	if p.isClosed {
		p.mu.Unlock()
		return nil, errors.New("worker pool is closed")
	}
	p.mu.Unlock()

	// Wait for the large slot here rather than in a worker, so that queued large
	// images don't keep workers from ordinary ones. The worker releases it.
	large := processor.IsLargeImage(data)
	if large {
		select {
		case p.largeSlot <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	resChan := p.chanPool.Get().(chan response)
	// NOTE: resChan is deliberately NOT recycled on the cancellation paths below.
	// A worker holding this job may still send into it after we return; recycling
	// would hand a stale response to the next caller. Dropping it is cheap — the
	// pool simply allocates a new one.

	j := job{
		ctx:        ctx,
		data:       data,
		isBackfill: isBackfill,
		widths:     widths,
		large:      large,
		onDone:     onDone,
		result:     resChan,
	}

	select {
	case p.jobChan <- j:
		enqueued = true
	case <-ctx.Done():
		if large {
			<-p.largeSlot
		}
		return nil, ctx.Err()
	}

	select {
	case res := <-resChan:
		p.chanPool.Put(resChan) // safe: buffer is empty and the worker is done
		return res.results, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
