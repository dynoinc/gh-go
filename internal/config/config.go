package config

import (
	"errors"
	"io/fs"
	"time"

	"github.com/joho/godotenv"
	"github.com/kelseyhightower/envconfig"
)

// Config holds application configuration
type Config struct {
	Port         int           `envconfig:"PORT" default:"5051"`
	DrainTimeout time.Duration `envconfig:"DRAIN_TIMEOUT" default:"10s"`
}

// Load loads configuration from environment variables and .env file
func Load() (*Config, error) {
	// Load .env file if it exists, but don't fail if it doesn't
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}

	var config Config
	if err := envconfig.Process("", &config); err != nil {
		return nil, err
	}

	if config.DrainTimeout <= 0 {
		return nil, errors.New("DRAIN_TIMEOUT must be positive")
	}

	return &config, nil
}
