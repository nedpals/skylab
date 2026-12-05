package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

var ErrInvalidEvent = errors.New("invalid event")

type HandlerFunc func(ctx context.Context, record *kgo.Record) error

type EventConsumer struct {
	client *kgo.Client
}

func NewEventConsumer(client *kgo.Client) *EventConsumer {
	return &EventConsumer{
		client: client,
	}
}

func (c *EventConsumer) Run(ctx context.Context, handler HandlerFunc) error {
	for ctx.Err() == nil {
		if err := c.pollAndProcess(ctx, handler); err != nil {
			return err
		}
	}

	return nil
}

func (c *EventConsumer) pollAndProcess(ctx context.Context, handler HandlerFunc) error {
	fetches := c.client.PollRecords(ctx, 1)
	if errs := fetches.Errors(); len(errs) > 0 {
		return fmt.Errorf("consumer run: %s", fmt.Sprint(errs))
	}

	iter := fetches.RecordIter()

	defer c.client.AllowRebalance()

	for !iter.Done() {
		record := iter.Next()
		if err := handler(ctx, record); err != nil {
			if errors.Is(err, ErrInvalidEvent) {
				c.client.CommitRecords(ctx, record)
			}
			return err
		}

		c.client.CommitRecords(ctx, record)
	}

	return nil
}
