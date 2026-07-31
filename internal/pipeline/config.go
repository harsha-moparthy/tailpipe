// Config for the tailpipe collector. Loaded from JSON; every threshold that
// is money is a decimal string, never a float (see internal/money).
package pipeline

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/harsha-moparthy/tailpipe/internal/money"
	"github.com/harsha-moparthy/tailpipe/internal/payload"
	"github.com/harsha-moparthy/tailpipe/internal/pricing"
	"github.com/harsha-moparthy/tailpipe/internal/tailsample"
)

// Config is the collector configuration file.
type Config struct {
	Listen      string `json:"listen"`
	StorageDir  string `json:"storage_dir"`
	DecisionLog string `json:"decision_log"`

	Ingest struct {
		// QueueBatches bounds decoded-but-unprocessed export batches. When
		// full the collector answers 429 + Retry-After: backpressure is a
		// contract with the client, not an OOM.
		QueueBatches int `json:"queue_batches"`
		// SamplerQueueSpans bounds the worker->sampler hand-off.
		SamplerQueueSpans int `json:"sampler_queue_spans"`
		// StoreQueue bounds decided-but-unwritten traces.
		StoreQueue   int   `json:"store_queue"`
		Workers      int   `json:"workers"`
		StoreWorkers int   `json:"store_workers"`
		MaxBodyBytes int64 `json:"max_body_bytes"`
	} `json:"ingest"`

	Sampling struct {
		DecisionWaitMS   int     `json:"decision_wait_ms"`
		KeepProbability  float64 `json:"keep_probability"`
		CostThresholdUSD string  `json:"cost_threshold_usd"`
		SlowThresholdMS  int     `json:"slow_threshold_ms"`
		MaxTraces        int     `json:"max_buffered_traces"`
		MaxMB            int     `json:"max_buffered_mb"`
	} `json:"sampling"`

	Payload payload.Config `json:"payload"`

	Pricing map[string]pricing.ModelPriceConfig `json:"pricing"`

	Accounting struct {
		DedupeRotationSec int `json:"dedupe_rotation_sec"`
	} `json:"accounting"`

	Storage struct {
		SealAtMB int `json:"seal_at_mb"`
	} `json:"storage"`
}

// LoadConfig reads and validates a config file.
func LoadConfig(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields() // a typo'd sampling knob must fail loudly, not default silently
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, nil
}

// Validate applies defaults and rejects contradictions.
func (c *Config) Validate() error {
	if c.Listen == "" {
		c.Listen = "127.0.0.1:4318"
	}
	if c.StorageDir == "" {
		return fmt.Errorf("storage_dir is required")
	}
	if c.DecisionLog == "" {
		return fmt.Errorf("decision_log is required")
	}
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&c.Ingest.QueueBatches, 256)
	def(&c.Ingest.SamplerQueueSpans, 65536)
	def(&c.Ingest.StoreQueue, 4096)
	def(&c.Ingest.Workers, 4)
	def(&c.Ingest.StoreWorkers, 2)
	if c.Ingest.MaxBodyBytes <= 0 {
		c.Ingest.MaxBodyBytes = 32 << 20
	}
	def(&c.Sampling.DecisionWaitMS, 2000)
	if c.Sampling.KeepProbability < 0 || c.Sampling.KeepProbability > 1 {
		return fmt.Errorf("keep_probability %v out of [0,1]", c.Sampling.KeepProbability)
	}
	if c.Sampling.CostThresholdUSD == "" {
		c.Sampling.CostThresholdUSD = "0.01"
	}
	if _, err := money.ParseUSD(c.Sampling.CostThresholdUSD); err != nil {
		return fmt.Errorf("cost_threshold_usd: %w", err)
	}
	def(&c.Sampling.SlowThresholdMS, 10000)
	def(&c.Sampling.MaxTraces, 200000)
	def(&c.Sampling.MaxMB, 1024)
	if c.Payload.Default.Mode == "" {
		c.Payload.Default = payload.Policy{Mode: payload.Drop}
	}
	if err := c.Payload.Validate(); err != nil {
		return fmt.Errorf("payload: %w", err)
	}
	if _, err := pricing.Load(c.Pricing); err != nil {
		return fmt.Errorf("pricing: %w", err)
	}
	def(&c.Accounting.DedupeRotationSec, 300)
	def(&c.Storage.SealAtMB, 64)
	return nil
}

func (c *Config) samplerConfig() tailsample.Config {
	th, _ := money.ParseUSD(c.Sampling.CostThresholdUSD) // validated at load
	return tailsample.Config{
		DecisionWait:      time.Duration(c.Sampling.DecisionWaitMS) * time.Millisecond,
		KeepHashThreshold: tailsample.ProbToThreshold(c.Sampling.KeepProbability),
		CostThreshold:     th,
		SlowThreshold:     time.Duration(c.Sampling.SlowThresholdMS) * time.Millisecond,
		MaxTraces:         c.Sampling.MaxTraces,
		MaxBytes:          int64(c.Sampling.MaxMB) << 20,
	}
}
