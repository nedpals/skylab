package kafka

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

type EventProducer struct {
	client *kgo.Client
}

func NewEventProducer(client *kgo.Client) *EventProducer {
	return &EventProducer{
		client: client,
	}
}

func (p *EventProducer) Publish(ctx context.Context, topic Topic, key string, eventId string, value []byte) error {
	record := &kgo.Record{
		Topic: string(topic),
		Key:   []byte(key),
		Value: value,
	}

	if len(eventId) != 0 {
		record.Headers = append(record.Headers, kgo.RecordHeader{
			Key:   "event_id",
			Value: []byte(eventId),
		})
	}

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish to %s: %w", topic, err)
	}

	return nil
}
