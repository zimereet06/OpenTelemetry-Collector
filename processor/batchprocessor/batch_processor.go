package batchprocessor

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.uber.org/multierr"
)

type batchProcessor struct {
	cfg          *Config
	nextConsumer consumer.Traces
	shards       []*batchShard
	mu           sync.Mutex
}

func (bp *batchProcessor) Start(ctx context.Context, host component.Host) error {
	return nil
}

func (bp *batchProcessor) Shutdown(ctx context.Context) error {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	var errs error
	for _, shard := range bp.shards {
		if err := shard.Shutdown(ctx); err != nil {
			errs = multierr.Append(errs, err)
		}
	}
	return errs
}

type batchShard struct {
	stopCh   chan struct{}
	doneCh   chan struct{}
	flushErr error
	bp       *batchProcessor
}

func (bs *batchShard) Shutdown(ctx context.Context) error {
	close(bs.stopCh)
	select {
	case <-bs.doneCh:
	case <-ctx.Done():
		return ctx.Err()
	}
	return bs.flushErr
}

func (bs *batchShard) run() {
	defer close(bs.doneCh)
	for {
		select {
		case <-bs.stopCh:
			bs.flushErr = bs.flush(context.Background())
			return
		}
	}
}

func (bs *batchShard) flush(ctx context.Context) error {
	// Mock flush logic that sends to nextConsumer and returns error
	return bs.bp.nextConsumer.ConsumeTraces(ctx, nil)
}
