//go:build unit

package service

import (
	"math"
	"testing"
)

// EnableOpenAIAdvancedSchedulerStickyWeightedForTest gives a serial handler test
// the advanced scheduler with sticky-weighted mode enabled, restoring exact prior state.
func EnableOpenAIAdvancedSchedulerStickyWeightedForTest(t testing.TB) {
	t.Helper()
	EnableOpenAIWeightedSchedulerForTest(t, false)
}

func EnableOpenAIWeightedSchedulerForTest(t testing.TB, subscriptionPriority bool) {
	t.Helper()
	previous, _ := openAIAdvancedSchedulerSettingCache.Load().(*cachedOpenAIAdvancedSchedulerSetting)
	t.Cleanup(func() { openAIAdvancedSchedulerSettingCache.Store(previous) })
	openAIAdvancedSchedulerSettingCache.Store(&cachedOpenAIAdvancedSchedulerSetting{
		enabled:                     true,
		stickyWeightedEnabled:       true,
		subscriptionPriorityEnabled: subscriptionPriority,
		expiresAt:                   math.MaxInt64,
	})
}
