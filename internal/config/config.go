// Package config reads settings from environment variables, with defaults for local runs.
package config

import (
	"os"
	"strconv"
	"time"

	"github.com/swordliongit/mediaflow/internal/queue"
)

func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func Int(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil && v > 0 {
		return v
	}
	return def
}

func Duration(key string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(key)); err == nil && v > 0 {
		return v
	}
	return def
}

// Queue settings must be identical in the API and the workers, so both read them here.
func Queue() queue.Config {
	d := queue.DefaultConfig()
	return queue.Config{
		MaxDeliver:    Int("JOB_MAX_ATTEMPTS", d.MaxDeliver),
		AckWait:       Duration("JOB_ACK_WAIT", d.AckWait),
		MaxAckPending: Int("JOB_MAX_IN_FLIGHT", d.MaxAckPending),
	}
}
