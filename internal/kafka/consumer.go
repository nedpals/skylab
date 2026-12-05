package kafka

import "github.com/twmb/franz-go/pkg/kgo"

type EventConsumer struct {
	client *kgo.Client
}

func NewEventConsumer(client *kgo.Client) *EventConsumer {
	return &EventConsumer{
		client: client,
	}
}
