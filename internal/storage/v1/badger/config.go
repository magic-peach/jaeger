// Copyright (c) 2024 The Jaeger Authors.
// SPDX-License-Identifier: Apache-2.0

package badger

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/asaskevich/govalidator"

	badgerstore "github.com/jaegertracing/jaeger/internal/storage/v1/badger/spanstore"
)

const (
	defaultMaintenanceInterval   time.Duration = 5 * time.Minute
	defaultMetricsUpdateInterval time.Duration = 10 * time.Second
	defaultTTL                   time.Duration = time.Hour * 72
	defaultDataDir               string        = string(os.PathSeparator) + "data"

	// EncodingProto and EncodingJSON are the values accepted by Config.Encoding, selecting
	// the on-disk encoding used for span values written to the store.
	EncodingProto = "protobuf"
	EncodingJSON  = "json"

	defaultEncoding = EncodingProto
)

var (
	defaultValueDir string = filepath.Join(defaultDataDir, "values")
	defaultKeysDir  string = filepath.Join(defaultDataDir, "keys")
)

// Config is badger's internal configuration data.
type Config struct {
	// TTL holds time-to-live configuration for the badger store.
	TTL TTL `mapstructure:"ttl"`
	// Directories contains the configuration for where items are stored. Ephemeral must be
	// set to false for this configuration to take effect.
	Directories Directories `mapstructure:"directories"`
	// Ephemeral, if set to true, will store data in a temporary file system.
	// If set to true, the configuration in Directories is ignored.
	Ephemeral bool `mapstructure:"ephemeral"`
	// SyncWrites, if set to true, will immediately sync all writes to disk. Note that
	// setting this field to true will affect write performance.
	SyncWrites bool `mapstructure:"consistency"`
	// MaintenanceInterval is the regular interval after which a maintenance job is
	// run on the values in the store.
	MaintenanceInterval time.Duration `mapstructure:"maintenance_interval"`
	// MetricsUpdateInterval is the regular interval after which metrics are collected
	// by Jaeger.
	MetricsUpdateInterval time.Duration `mapstructure:"metrics_update_interval"`
	// ReadOnly opens the data store in read-only mode. Multiple instances can open the same
	// store in read-only mode. Values still in the write-ahead-log must be replayed before opening.
	ReadOnly bool `mapstructure:"read_only"`
	// Encoding selects the on-disk encoding used for span values written to the store: either
	// "protobuf" (the default) or "json". The encoding is recorded per span, so changing this
	// setting is safe even on a store that already has data written with a different encoding.
	Encoding string `mapstructure:"encoding"`
}

type TTL struct {
	// SpanStore holds the amount of time that the span store data is stored.
	// Once this duration has passed for a given key, span store data will
	// no longer be accessible.
	Spans time.Duration `mapstructure:"spans"`
}

type Directories struct {
	// Keys contains the directory in which the keys are stored.
	Keys string `mapstructure:"keys"`
	// Values contains the directory in which the values are stored.
	Values string `mapstructure:"values"`
}

func DefaultConfig() *Config {
	defaultBadgerDataDir := getCurrentExecutableDir()
	return &Config{
		TTL: TTL{
			Spans: defaultTTL,
		},
		SyncWrites: false, // Performance over durability
		Ephemeral:  true,  // Default is ephemeral storage
		Directories: Directories{
			Keys:   defaultBadgerDataDir + defaultKeysDir,
			Values: defaultBadgerDataDir + defaultValueDir,
		},
		MaintenanceInterval:   defaultMaintenanceInterval,
		MetricsUpdateInterval: defaultMetricsUpdateInterval,
		Encoding:              defaultEncoding,
	}
}

func getCurrentExecutableDir() string {
	// We ignore the error, this will fail later when trying to start the store
	exec, _ := os.Executable()
	return filepath.Dir(exec)
}

func (c *Config) Validate() error {
	if err := c.validateEncoding(); err != nil {
		return err
	}
	_, err := govalidator.ValidateStruct(c)
	return err
}

func (c *Config) validateEncoding() error {
	switch c.Encoding {
	case "", EncodingProto, EncodingJSON:
		return nil
	default:
		return fmt.Errorf("unsupported badger encoding %q, expected %q or %q", c.Encoding, EncodingProto, EncodingJSON)
	}
}

// encodingType maps the configured Encoding string to the badgerstore.EncodingType the span
// writer expects, defaulting to protobuf for an empty or unrecognized value. Validate should
// be called first to reject an unrecognized value; this is the last line of defense.
func (c *Config) encodingType() badgerstore.EncodingType {
	if c.Encoding == EncodingJSON {
		return badgerstore.JSONEncoding
	}
	return badgerstore.ProtoEncoding
}
