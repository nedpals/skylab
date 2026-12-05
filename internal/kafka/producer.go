package kafka

import (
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
