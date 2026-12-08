package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
)

var ErrInvalidEvent = errors.New("invalid event")

var ErrMissingHandler = errors.New("event has missing handler")

type HandlerFunc func(ctx context.Context, record *Record) error

type MiddlewareFunc func(ctx context.Context, record *Record) error

type EventConsumer struct {
	client      *kgo.Client
	middlewares []MiddlewareFunc
	handlers    map[Topic]HandlerFunc
}

func NewEventConsumer(client *kgo.Client) *EventConsumer {
	return &EventConsumer{
		client:      client,
		middlewares: []MiddlewareFunc{},
		handlers:    map[Topic]HandlerFunc{},
	}
}

func (c *EventConsumer) Handle(topic Topic, handler HandlerFunc) {
	if c.handlers == nil {
		c.handlers = map[Topic]HandlerFunc{}
	}

	c.handlers[topic] = handler
}

func (c *EventConsumer) Middlware(middlewareFunc MiddlewareFunc) {
	if c.middlewares == nil {
		c.middlewares = []MiddlewareFunc{}
	}

	c.middlewares = append(c.middlewares, middlewareFunc)
}

func (c *EventConsumer) Run(ctx context.Context) error {
	if len(c.handlers) == 0 {
		return errors.New("consumer has no registered handlers")
	}

	// consume the topics with registered handlers
	topics := make([]string, 0, len(c.handlers))
	for topic := range c.handlers {
		topics = append(topics, string(topic))
	}

	c.client.AddConsumeTopics(topics...)

	for ctx.Err() == nil {
		if err := c.pollAndProcess(ctx); err != nil {
			return err
		}
	}

	return nil
}

func (c *EventConsumer) pollAndProcess(ctx context.Context) error {
	defer c.client.AllowRebalance()

	fetches := c.client.PollRecords(ctx, 1)
	if errs := fetches.Errors(); len(errs) > 0 {
		return fmt.Errorf("consumer run: %s", fmt.Sprint(errs))
	}

	iter := fetches.RecordIter()

	for !iter.Done() {
		record := iter.Next()

		if err := c.handleRecord(ctx, (*Record)(record)); err != nil {
			if !errors.Is(err, ErrInvalidEvent) {
				slog.Error("error processing event", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
				return err
			}

			// TODO: move it to dead-letter topics
			slog.Warn("skipping invalid event", "offset", record.Offset, "error", err)
		}

		if err := c.client.CommitRecords(ctx, record); err != nil {
			return fmt.Errorf("commit record: %w", err)
		}
	}

	return nil
}

func (c *EventConsumer) handleRecord(ctx context.Context, record *Record) error {
	topicFromRecord := Topic(record.Topic)
	handler, found := c.handlers[topicFromRecord]
	if !found {
		return ErrMissingHandler
	}

	for _, middle := range c.middlewares {
		if err := middle(ctx, record); err != nil {
			return err
		}
	}

	return handler(ctx, record)
}
