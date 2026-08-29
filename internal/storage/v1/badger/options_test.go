// Copyright (c) 2018 The Jaeger Authors.
// SPDX-License-Identifier: Apache-2.0

package badger

import (
	"flag"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	badgerstore "github.com/jaegertracing/jaeger/internal/storage/v1/badger/spanstore"
)

func TestDefaultConfigParsing(t *testing.T) {
	cfg := DefaultConfig()

	assert.True(t, cfg.Ephemeral)
	assert.False(t, cfg.SyncWrites)
	assert.Equal(t, time.Duration(72*time.Hour), cfg.TTL.Spans)
	assert.Equal(t, EncodingProto, cfg.Encoding)
}

func TestParseConfig(t *testing.T) {
	cfg := &Config{
		Ephemeral:  false,
		SyncWrites: true,
		TTL: TTL{
			Spans: 168 * time.Hour,
		},
		Directories: Directories{
			Keys:   "/var/lib/badger",
			Values: "/mnt/slow/badger",
		},
		ReadOnly: false,
	}

	assert.False(t, cfg.Ephemeral)
	assert.True(t, cfg.SyncWrites)
	assert.Equal(t, time.Duration(168*time.Hour), cfg.TTL.Spans)
	assert.Equal(t, "/var/lib/badger", cfg.Directories.Keys)
	assert.Equal(t, "/mnt/slow/badger", cfg.Directories.Values)
	assert.False(t, cfg.ReadOnly)
}

func TestReadOnlyConfig(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ReadOnly = true
	assert.True(t, cfg.ReadOnly)
}

func TestEncodingFlags(t *testing.T) {
	tests := []struct {
		name             string
		cmd              []string
		expectedEncoding string
	}{
		{
			name:             "default",
			cmd:              []string{},
			expectedEncoding: EncodingProto,
		},
		{
			name:             "json",
			cmd:              []string{"--badger.encoding=json"},
			expectedEncoding: EncodingJSON,
		},
		{
			name:             "protobuf",
			cmd:              []string{"--badger.encoding=protobuf"},
			expectedEncoding: EncodingProto,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := DefaultConfig()
			v := viper.New()
			command := cobra.Command{}
			flagSet := &flag.FlagSet{}
			cfg.AddFlags(flagSet)
			command.PersistentFlags().AddGoFlagSet(flagSet)
			v.BindPFlags(command.PersistentFlags())

			err := command.ParseFlags(test.cmd)
			require.NoError(t, err)

			parsed := &Config{}
			parsed.InitFromViper(v, zap.NewNop())
			assert.Equal(t, test.expectedEncoding, parsed.Encoding)
		})
	}
}

func TestConfig_EncodingType(t *testing.T) {
	tests := []struct {
		name     string
		encoding string
		expected badgerstore.EncodingType
	}{
		{name: "empty falls back to protobuf", encoding: "", expected: badgerstore.ProtoEncoding},
		{name: "protobuf", encoding: EncodingProto, expected: badgerstore.ProtoEncoding},
		{name: "json", encoding: EncodingJSON, expected: badgerstore.JSONEncoding},
		{name: "unrecognized falls back to protobuf", encoding: "garbage", expected: badgerstore.ProtoEncoding},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := &Config{Encoding: test.encoding}
			assert.Equal(t, test.expected, cfg.encodingType())
		})
	}
}

func TestConfig_Validate_Encoding(t *testing.T) {
	require.NoError(t, (&Config{Encoding: ""}).Validate())
	require.NoError(t, (&Config{Encoding: EncodingProto}).Validate())
	require.NoError(t, (&Config{Encoding: EncodingJSON}).Validate())
	require.Error(t, (&Config{Encoding: "garbage"}).Validate())
}
