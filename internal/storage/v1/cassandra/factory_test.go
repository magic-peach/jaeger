// Copyright (c) 2019 The Jaeger Authors.
// Copyright (c) 2017 Uber Technologies, Inc.
// SPDX-License-Identifier: Apache-2.0

package cassandra

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configtls"
	"go.uber.org/zap"

	"github.com/jaegertracing/jaeger-idl/model/v1"
	"github.com/jaegertracing/jaeger/internal/metrics"
	"github.com/jaegertracing/jaeger/internal/storage/cassandra/config"
	"github.com/jaegertracing/jaeger/internal/storage/cassandra/mocks"
	cdepstore "github.com/jaegertracing/jaeger/internal/storage/v1/cassandra/dependencystore"
)

func TestConfigureFromOptions(t *testing.T) {
	f := NewFactory()
	o := NewOptions()
	f.ConfigureFromOptions(o)
	assert.Equal(t, o, f.Options)
	assert.Equal(t, o.GetConfig(), f.config)
}

func TestFactory_Purge(t *testing.T) {
	f := NewFactory()
	var (
		session = &mocks.Session{}
		query   = &mocks.Query{}
	)
	session.On("Query", mock.AnythingOfType("string"), mock.Anything).Return(query)
	query.On("Exec").Return(nil)
	f.session = session

	err := f.Purge(context.Background())
	require.NoError(t, err)

	session.AssertCalled(t, "Query", mock.AnythingOfType("string"), mock.Anything)
	query.AssertCalled(t, "Exec")
}

// TestFactory_CreateDependencyReader verifies the factory threads
// config.Schema.DependenciesTSBucket through to the created DependencyStore: writing a
// dependency truncates its timestamp using the configured bucket width, not the storage's
// built-in default.
func TestFactory_CreateDependencyReader(t *testing.T) {
	f := NewFactory()
	f.config.Schema.DependenciesTSBucket = 2 * time.Hour

	session := &mocks.Session{}
	probeQuery := &mocks.Query{}
	session.On("Query", "SELECT ts from dependencies_v2 limit 1;").Return(probeQuery)
	probeQuery.On("Exec").Return(nil) // GetDependencyVersion probe succeeds -> V2
	f.session = session
	f.metricsFactory = metrics.NullFactory
	f.logger = zap.NewNop()

	reader, err := f.CreateDependencyReader()
	require.NoError(t, err)
	store, ok := reader.(*cdepstore.DependencyStore)
	require.True(t, ok)

	writeQuery := &mocks.Query{}
	writeQuery.On("Exec").Return(nil)
	var args []any
	captureArgs := mock.MatchedBy(func(v []any) bool {
		args = v
		return true
	})
	session.On("Query", mock.AnythingOfType("string"), captureArgs).Return(writeQuery)

	ts := time.Date(2017, time.January, 24, 11, 15, 0, 0, time.UTC)
	err = store.WriteDependencies(ts, []model.DependencyLink{{Parent: "a", Child: "b", CallCount: 1}})
	require.NoError(t, err)

	require.Len(t, args, 3)
	bucket, ok := args[1].(time.Time)
	require.True(t, ok, "expecting second arg as time.Time")
	assert.Equal(t, time.Date(2017, time.January, 24, 10, 0, 0, 0, time.UTC), bucket)
}

func TestNewSessionErrors(t *testing.T) {
	t.Run("NewCluster error", func(t *testing.T) {
		cfg := &config.Configuration{
			Connection: config.Connection{
				TLS: configtls.ClientConfig{
					Config: configtls.Config{
						CAFile: "foobar",
					},
				},
			},
		}
		_, err := NewSession(cfg)
		require.ErrorContains(t, err, "failed to load TLS config")
	})
	t.Run("CreateSession error", func(t *testing.T) {
		cfg := &config.Configuration{}
		_, err := NewSession(cfg)
		require.ErrorContains(t, err, "no hosts provided")
	})
	t.Run("CreateSession error with schema", func(t *testing.T) {
		cfg := &config.Configuration{
			Schema: config.Schema{
				CreateSchema: true,
			},
		}
		_, err := NewSession(cfg)
		require.ErrorContains(t, err, "no hosts provided")
	})
}

func TestIsArchiveCapable(t *testing.T) {
	tests := []struct {
		name           string
		archiveEnabled bool
		expected       bool
	}{
		{
			name:           "archive capable",
			archiveEnabled: true,
			expected:       true,
		},
		{
			name:           "not capable",
			archiveEnabled: false,
			expected:       false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			factory := &Factory{
				Options: &Options{
					ArchiveEnabled: test.archiveEnabled,
				},
			}
			result := factory.IsArchiveCapable()
			require.Equal(t, test.expected, result)
		})
	}
}
