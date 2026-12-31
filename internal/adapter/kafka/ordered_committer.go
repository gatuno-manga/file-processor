package kafka

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// inflightMessage stands in for the reader while a message is being handled: it
// records that the message may be committed and leaves the actual commit to
// orderedCommitter.
type inflightMessage struct {
	msg         kafka.Message
	done        chan struct{}
	committable bool
	// onCommitted, if set, runs once the message is committed in the reader.
	onCommitted func(ctx context.Context)
}

// CommitMessages fails on a cancelled context, as the real reader does, so a
// message cut short by shutdown stays uncommitted.
func (f *inflightMessage) CommitMessages(ctx context.Context, _ ...kafka.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.committable = true
	return nil
}

// orderedCommitter commits messages in fetch order even when their handlers
// finish out of order. A Kafka commit is a high-water mark: committing offset N
// also acknowledges everything before it, so N has to wait for all of them.
type orderedCommitter struct {
	reader  messageCommitter
	pending chan *inflightMessage
	stopped chan struct{}
	after   sync.WaitGroup
}

func newOrderedCommitter(ctx context.Context, reader messageCommitter, capacity int) *orderedCommitter {
	c := &orderedCommitter{
		reader:  reader,
		pending: make(chan *inflightMessage, capacity),
		stopped: make(chan struct{}),
	}
	go c.run(ctx)
	return c
}

// track must be called in fetch order. The caller must close done on the
// returned message once it is settled. It blocks while the oldest unsettled
// message holds back too many finished ones.
func (c *orderedCommitter) track(m kafka.Message) *inflightMessage {
	f := &inflightMessage{msg: m, done: make(chan struct{})}
	c.pending <- f
	return f
}

// drain waits until every tracked message is settled and committed. Their
// onCommitted calls may still be running: see waitCallbacks.
func (c *orderedCommitter) drain() {
	close(c.pending)
	<-c.stopped
}

// waitCallbacks must be called after drain.
func (c *orderedCommitter) waitCallbacks() {
	c.after.Wait()
}

func (c *orderedCommitter) run(ctx context.Context) {
	defer close(c.stopped)

	gap := false
	for f := range c.pending {
		<-f.done
		gap = gap || !f.committable
		if gap {
			continue
		}
		if err := c.reader.CommitMessages(ctx, f.msg); err != nil {
			slog.Error("failed to commit image message", "error", err, "offset", f.msg.Offset)
			continue
		}
		if f.onCommitted != nil {
			c.after.Add(1)
			go c.runOnCommitted(ctx, f)
		}
	}
}

// runOnCommitted outlives ctx's cancellation: the message will not be delivered
// again, so this is the only chance to run its callback.
func (c *orderedCommitter) runOnCommitted(ctx context.Context, f *inflightMessage) {
	defer c.after.Done()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), onCommittedTimeout)
	defer cancel()
	f.onCommitted(ctx)
}

// withDrainPeriod returns a context that outlives ctx by at most grace, so work
// already started can finish after shutdown is requested.
func withDrainPeriod(ctx context.Context, grace time.Duration) (context.Context, context.CancelFunc) {
	drainCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-time.After(grace):
			cancel()
		case <-drainCtx.Done():
		}
	})
	return drainCtx, func() {
		stop()
		cancel()
	}
}
