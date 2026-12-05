package redis

import (
	"github.com/nedpals/skylab/internal/config"
	"github.com/redis/go-redis/v9"
)

func New(cfg config.Config) *redis.Client {
	client := redis.NewClient(&redis.Options{
		Addr: cfg.RedisAddr,
		DB:   0,
	})
	return client
}
