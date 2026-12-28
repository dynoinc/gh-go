package config

import (
	"errors"
	"time"

	"github.com/kelseyhightower/envconfig"
)

// Config holds application configuration
type Config struct {
	Port         int           `envconfig:"PORT" default:"5051"`
	DrainTimeout time.Duration `envconfig:"DRAIN_TIMEOUT" default:"10s"`
}

// Load reads configuration from the process environment.
func Load() (*Config, error) {
	var config Config
	if err := envconfig.Process("", &config); err != nil {
		return nil, err
	}

	if config.DrainTimeout <= 0 {
		return nil, errors.New("DRAIN_TIMEOUT must be positive")
	}

	return &config, nil
}
