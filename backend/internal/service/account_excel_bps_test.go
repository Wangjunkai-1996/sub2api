package service

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAccountExcelBPSModelSelectionUsesMappedModel(t *testing.T) {
	account := &Account{
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Credentials: map[string]any{"model_mapping": map[string]any{"excel": "gpt-6-astra"}},
		Extra:       map[string]any{"openai_excel_bps": true, "openai_excel_bps_models": []any{"gpt-6-astra"}},
	}

	require.True(t, account.IsExcelBPSEnabledForModel("excel"))
	require.False(t, account.IsExcelBPSEnabledForModel("gpt-5.5"))
	require.False(t, account.IsExcelBPSEnabledForModel(""))

	account.Extra["openai_excel_bps_models"] = nil
	require.False(t, account.IsExcelBPSEnabledForModel("excel"), "an explicit malformed list must fail closed")
	delete(account.Extra, "openai_excel_bps_models")
	require.True(t, account.IsExcelBPSEnabledForModel("excel"), "legacy accounts without a list remain account-wide")
}

func TestAccountExcelBPSOptionsRequireBPS(t *testing.T) {
	account := &Account{Platform: PlatformOpenAI, Type: AccountTypeOAuth, Extra: map[string]any{
		"openai_excel_bps_cache_creation_as_input": true,
		"openai_excel_bps_auto_disable_on_403":     true,
	}}
	require.False(t, account.IsExcelBPSCacheCreationAsInputEnabled())
	require.False(t, account.IsExcelBPSAutoDisableOn403Enabled())

	account.Extra["openai_excel_bps"] = true
	require.True(t, account.IsExcelBPSCacheCreationAsInputEnabled())
	require.True(t, account.IsExcelBPSAutoDisableOn403Enabled())
}

func TestExcelBPSCompatModelRequiresResponsesEndpoint(t *testing.T) {
	account := &Account{
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Credentials: map[string]any{"model_mapping": map[string]any{"excel": "gpt-6-astra"}},
		Extra:       map[string]any{"openai_excel_bps": true, "openai_excel_bps_models": []any{"gpt-6-astra"}},
	}

	model, ok := excelBPSCompatModel(account, []byte(`{"model":"excel"}`), "")
	require.True(t, ok)
	require.Equal(t, "gpt-6-astra", model)
	_, ok = excelBPSCompatModel(account, []byte(`{"model":"gpt-5.5"}`), "")
	require.False(t, ok)
	_, ok = excelBPSCompatModel(account, []byte(`{"model":"gpt-5.5"}`), "gpt-6-astra")
	require.True(t, ok)
}
