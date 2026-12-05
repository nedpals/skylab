package kafka

import (
	"github.com/nedpals/skylab/internal/config"
	"github.com/twmb/franz-go/pkg/kgo"
)

func New(cfg config.Config) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers...),
	)
	if err != nil {
		return nil, err
	}
	return client, nil
}
