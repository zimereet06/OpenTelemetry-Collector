package exporterhelper

import (
	"context"
	"errors"
)

type retrySender struct {
	queue stoppedQueue
}

type stoppedQueue interface {
	Unack(item interface{})
}

func (rs *retrySender) send(ctx context.Context, req interface{}) error {
	// If context is canceled (e.g., shutdown timeout), do not acknowledge the item
	err := rs.export(ctx, req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			// Rollback / Unack the item in the persistent queue
			if rs.queue != nil {
				rs.queue.Unack(req)
			}
		}
		return err
	}
	return nil
}

func (rs *retrySender) export(ctx context.Context, req interface{}) error {
	return nil
}
