package repository

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFilterSchedulerExtraPreservesExcelBPSBillingPolicy(t *testing.T) {
	filtered := filterSchedulerExtra(map[string]any{
		"openai_excel_bps":                         true,
		"openai_excel_bps_auto_disable_on_403":     true,
		"openai_excel_bps_cache_creation_as_input": true,
		"openai_excel_bps_models":                  []any{"gpt-6-astra"},
		"private_value":                            "drop",
	})

	require.Equal(t, true, filtered["openai_excel_bps"])
	require.Equal(t, true, filtered["openai_excel_bps_auto_disable_on_403"])
	require.Equal(t, true, filtered["openai_excel_bps_cache_creation_as_input"])
	require.Equal(t, []any{"gpt-6-astra"}, filtered["openai_excel_bps_models"])
	require.NotContains(t, filtered, "private_value")
}
