package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDefaultLimitsMatchesLegacyConstants(t *testing.T) {
	d := DefaultLimits()
	require.Equal(t, 20, d.MaxRecallCountPerInstance)
	require.Equal(t, 5, d.NodeRetryMax)
	require.Equal(t, 3, d.HTTPCallDefaultRetryCount)
	require.Equal(t, 2, d.ServiceTaskDefaultRetryCount)
	require.Equal(t, time.Second, d.NodeRetryBackoffUnit)
	require.Equal(t, 3, d.MaxToStarterRestarts)
	require.Equal(t, 10, d.MaxSubProcessDepth)
	require.Equal(t, 500, d.StuckInstanceBatchLimit)
	require.EqualValues(t, 50000, d.FormStatsMaxInstances)
	require.Equal(t, 256*1024, d.FormSnapshotMaxBytes)
	require.Equal(t, 10, d.MaxActionAttachments)
	require.EqualValues(t, 50<<20, d.MaxAttachmentBytes)
	require.Equal(t, 10000, d.HTTPCallDefaultTimeoutMs)
	require.Equal(t, 120, d.AIAgentDefaultTimeoutSec)
}

func TestLimitsWithDefaultsAndValidate(t *testing.T) {
	var zero Limits
	require.Equal(t, DefaultLimits(), zero.WithDefaults(), "零值全部回落默认")
	require.NoError(t, zero.Validate(), "零值合法（表示默认）")

	custom := Limits{MaxRecallCountPerInstance: 2, NodeRetryMax: 1, FormSnapshotMaxBytes: 1024, NodeRetryBackoffUnit: 10 * time.Millisecond}
	got := custom.WithDefaults()
	require.Equal(t, 2, got.MaxRecallCountPerInstance)
	require.Equal(t, 1, got.NodeRetryMax)
	require.Equal(t, 1024, got.FormSnapshotMaxBytes)
	require.Equal(t, 10*time.Millisecond, got.NodeRetryBackoffUnit)
	require.Equal(t, DefaultLimits().MaxSubProcessDepth, got.MaxSubProcessDepth, "未设置字段回落默认")

	require.NoError(t, custom.Validate())
	require.Error(t, Limits{MaxRecallCountPerInstance: -1}.Validate())
	require.Error(t, Limits{NodeRetryBackoffUnit: -time.Second}.Validate())
	require.Error(t, Limits{FormStatsMaxInstances: -1}.Validate())
}

func TestConfigValidateRejectsNegativeLimits(t *testing.T) {
	c := &Config{Database: &DatabaseConfig{Driver: "postgres", Dsn: "host=localhost"},
		Limits: &Limits{MaxActionAttachments: -2}}
	err := c.Validate()
	require.Error(t, err)
	require.Contains(t, err.Error(), "limits.max_action_attachments")

	c.Limits = &Limits{MaxActionAttachments: 2}
	require.NoError(t, c.Validate())
}
