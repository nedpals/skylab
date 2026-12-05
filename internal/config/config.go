package config

import (
	"os"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	HTTPAddr     string
	DatabaseURL  string
	RedisURL     string
	KafkaBrokers []string
}

func IsDevelopment() bool {
	return getEnvOrDefault("SKYLAB_ENVIRONMENT", "development") == "development"
}

func Load() Config {
	if IsDevelopment() {
		// load dotenv files
		_ = godotenv.Load()
	}

	return Config{
		HTTPAddr:     getEnvOrDefault("HTTP_ADDR", ":7373"),
		DatabaseURL:  os.Getenv("DATABASE_URL"),
		RedisURL:     getEnvOrDefault("REDIS_ADDR", "redis://localhost:6379/0"),
		KafkaBrokers: strings.Split(getEnvOrDefault("KAFKA_HOST", "localhost:9092"), ","),
	}
}

func getEnvOrDefault(envName string, fallback string) string {
	envValue, hasEnv := os.LookupEnv(envName)
	if !hasEnv {
		return fallback
	}
	return envValue
}
