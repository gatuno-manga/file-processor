package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luis/file-processor/internal/port"
	"github.com/segmentio/kafka-go"
)

type commitLog struct {
	mu      sync.Mutex
	offsets []int64
}

func (l *commitLog) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, m := range msgs {
		l.offsets = append(l.offsets, m.Offset)
	}
	return nil
}

func (l *commitLog) snapshot() []int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.offsets)
}

func imageMessage(offset int64) kafka.Message {
	payload, _ := json.Marshal(ImageProcessingRequestedEvent{RawBucket: "b", RawPath: fmt.Sprint(offset)})
	return kafka.Message{Value: payload, Offset: offset}
}

// newConsumeFixture serves msgs and then blocks until shutdown, like an idle topic.
func newConsumeFixture(concurrency int, msgs ...kafka.Message) (*KafkaAdapter, *commitLog) {
	commits := &commitLog{}
	next := 0
	return &KafkaAdapter{
		reader: &mockKafkaReader{
			fetchFunc: func(ctx context.Context) (kafka.Message, error) {
				if next < len(msgs) {
					next++
					return msgs[next-1], nil
				}
				<-ctx.Done()
				return kafka.Message{}, ctx.Err()
			},
			commitFunc: commits.CommitMessages,
		},
		dlqWriter:      &mockKafkaWriter{},
		imageSemaphore: make(chan struct{}, concurrency),
		maxTries:       1,
		retryBackoff:   time.Millisecond,
		processTimeout: 10 * time.Second,
	}, commits
}

func ignoreCommitted(context.Context, port.ImageProcessingRequest) {}

func startConsume(ctx context.Context, a *KafkaAdapter, handler func(context.Context, port.ImageProcessingRequest) error) <-chan struct{} {
	return startConsumeWithCommitted(ctx, a, handler, ignoreCommitted)
}

func startConsumeWithCommitted(ctx context.Context, a *KafkaAdapter, handler func(context.Context, port.ImageProcessingRequest) error, onCommitted func(context.Context, port.ImageProcessingRequest)) <-chan struct{} {
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		a.Consume(ctx, handler, onCommitted)
	}()
	return stopped
}

func waitFor(t *testing.T, what string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// Committing a later offset also acknowledges every earlier one, so a crash
// while the slow image is still running would lose it if anything behind it
// had been committed, including messages rejected without processing.
func TestConsume_SlowMessageHoldsBackLaterCommits(t *testing.T) {
	a, commits := newConsumeFixture(3, imageMessage(1), kafka.Message{Value: []byte("not json"), Offset: 2}, imageMessage(3))

	releaseSlow, fastDone := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := startConsume(ctx, a, func(_ context.Context, req port.ImageProcessingRequest) error {
		if req.RawPath == "1" {
			<-releaseSlow
			return nil
		}
		close(fastDone)
		return nil
	})

	waitFor(t, "the later message to be handled while the first is running", fastDone)
	time.Sleep(50 * time.Millisecond)
	if got := commits.snapshot(); len(got) != 0 {
		t.Errorf("offsets %v were committed while offset 1 was still being processed", got)
	}

	close(releaseSlow)
	cancel()
	waitFor(t, "Consume to return", stopped)
	if got := commits.snapshot(); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Errorf("commits = %v, want [1 2 3]", got)
	}
}

func TestConsume_BoundsConcurrency(t *testing.T) {
	const limit = 2
	a, _ := newConsumeFixture(limit, imageMessage(1), imageMessage(2), imageMessage(3), imageMessage(4))

	started, release := make(chan struct{}, 4), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := startConsume(ctx, a, func(context.Context, port.ImageProcessingRequest) error {
		started <- struct{}{}
		<-release
		return nil
	})

	for range limit {
		waitFor(t, "a handler to start", started)
	}
	select {
	case <-started:
		t.Errorf("more than %d handlers ran at once", limit)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	cancel()
	waitFor(t, "Consume to return", stopped)
}

// An image that finishes during shutdown must be committed, or it is redelivered
// and processed all over again.
func TestConsume_ShutdownLetsInflightMessageFinish(t *testing.T) {
	a, commits := newConsumeFixture(1, imageMessage(1))

	started, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := startConsume(ctx, a, func(msgCtx context.Context, _ port.ImageProcessingRequest) error {
		close(started)
		<-release
		return msgCtx.Err()
	})

	waitFor(t, "the handler to start", started)
	cancel()
	select {
	case <-stopped:
		t.Fatal("Consume returned before the in-flight message finished")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	waitFor(t, "Consume to return", stopped)
	if got := commits.snapshot(); !slices.Equal(got, []int64{1}) {
		t.Errorf("commits = %v, want [1]", got)
	}
}

// onCommitted deletes the original. If it ran while an earlier message holds the
// commit back, a restart would redeliver a message whose original is gone and
// dead-letter an image that was already completed.
func TestConsume_OnCommittedWaitsForTheCommit(t *testing.T) {
	a, commits := newConsumeFixture(2, imageMessage(1), imageMessage(2))

	releaseSlow, fastDone := make(chan struct{}), make(chan struct{})
	committed := make(chan string, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := startConsumeWithCommitted(ctx, a, func(_ context.Context, req port.ImageProcessingRequest) error {
		if req.RawPath == "1" {
			<-releaseSlow
		} else {
			close(fastDone)
		}
		return nil
	}, func(_ context.Context, req port.ImageProcessingRequest) {
		if !slices.Contains(commits.snapshot(), map[string]int64{"1": 1, "2": 2}[req.RawPath]) {
			t.Errorf("onCommitted ran for %q before its commit", req.RawPath)
		}
		committed <- req.RawPath
	})

	waitFor(t, "the later message to be handled", fastDone)
	select {
	case p := <-committed:
		t.Errorf("onCommitted ran for %q while message 1 was still being processed", p)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseSlow)
	cancel()
	waitFor(t, "Consume to return", stopped)
	if got := len(committed); got != 2 {
		t.Errorf("onCommitted ran %d times before Consume returned, want 2", got)
	}
}

// Whoever replays the dead-letter topic, or receives an uncommitted message
// again, needs the original.
func TestConsume_OnCommittedSkipsUnfinishedMessages(t *testing.T) {
	for _, tc := range []struct {
		name      string
		handler   func(context.Context, port.ImageProcessingRequest) error
		commitErr error
	}{
		{"dead-lettered", func(context.Context, port.ImageProcessingRequest) error { return errors.New("corrupt image") }, nil},
		{"panicked", func(context.Context, port.ImageProcessingRequest) error { panic("boom") }, nil},
		{"commit failed", func(context.Context, port.ImageProcessingRequest) error { return nil }, errors.New("rebalanced")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _ := newConsumeFixture(1, imageMessage(1))
			settled := make(chan struct{})
			a.reader.(*mockKafkaReader).commitFunc = func(context.Context, ...kafka.Message) error {
				close(settled)
				return tc.commitErr
			}

			var calls atomic.Int32
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stopped := startConsumeWithCommitted(ctx, a, tc.handler, func(context.Context, port.ImageProcessingRequest) { calls.Add(1) })
			waitFor(t, "the message to be settled", settled)
			cancel()
			waitFor(t, "Consume to return", stopped)
			if got := calls.Load(); got != 0 {
				t.Errorf("onCommitted ran %d times, want 0", got)
			}
		})
	}
}

// A committed message is never redelivered, so a deletion skipped because of the
// shutdown would leave the original behind for good.
func TestOrderedCommitter_OnCommittedSurvivesShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := newOrderedCommitter(ctx, committerFunc(func(context.Context) error {
		cancel()
		return nil
	}), 1)

	var ctxErr error
	hasDeadline := false
	f := c.track(kafka.Message{Offset: 1})
	f.committable = true
	f.onCommitted = func(ctx context.Context) {
		ctxErr = ctx.Err()
		_, hasDeadline = ctx.Deadline()
	}
	close(f.done)
	c.drain()
	c.waitCallbacks()

	if ctxErr != nil {
		t.Errorf("onCommitted got a context already done: %v", ctxErr)
	}
	if !hasDeadline {
		t.Error("onCommitted has no deadline, so it could hold the shutdown past the grace period")
	}
}

// A reader left open during a slow deletion starts another long poll, which its
// Close then has to wait for, past the container's stop grace period.
func TestConsume_ClosesReaderWithoutWaitingForCallbacks(t *testing.T) {
	a, _ := newConsumeFixture(1, imageMessage(1))
	closed := make(chan struct{})
	a.reader.(*mockKafkaReader).closeFunc = func() error {
		close(closed)
		return nil
	}

	deleting, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := startConsumeWithCommitted(ctx, a,
		func(context.Context, port.ImageProcessingRequest) error { return nil },
		func(context.Context, port.ImageProcessingRequest) {
			close(deleting)
			<-release
		})

	waitFor(t, "the callback to start", deleting)
	cancel()
	waitFor(t, "the reader to be closed", closed)
	select {
	case <-stopped:
		t.Error("Consume returned while a callback was still running")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	waitFor(t, "Consume to return", stopped)
}

type committerFunc func(context.Context) error

func (f committerFunc) CommitMessages(ctx context.Context, _ ...kafka.Message) error { return f(ctx) }

func TestOrderedCommitter_StopsAtUncommittableMessage(t *testing.T) {
	commits := &commitLog{}
	c := newOrderedCommitter(context.Background(), commits, 3)

	for i, committable := range []bool{true, false, true} {
		f := c.track(kafka.Message{Offset: int64(i + 1)})
		f.committable = committable
		close(f.done)
	}
	c.drain()

	if got := commits.snapshot(); !slices.Equal(got, []int64{1}) {
		t.Errorf("commits = %v, want only [1], the one before the unfinished message", got)
	}
}

func TestWithDrainPeriod_CancelsAfterGrace(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	ctx, stop := withDrainPeriod(parent, 50*time.Millisecond)
	defer stop()

	cancelParent()
	if ctx.Err() != nil {
		t.Error("work context was cancelled together with its parent")
	}
	waitFor(t, "the drain period to expire", ctx.Done())
}
