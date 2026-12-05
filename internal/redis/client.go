package redis

import (
	"github.com/nedpals/skylab/internal/config"
	"github.com/redis/go-redis/v9"
)

func New(cfg config.Config) (*redis.Client, error) {
	opts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return nil, err
	}

	client := redis.NewClient(opts)
	return client, err
}
