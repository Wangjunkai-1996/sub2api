<template>
  <div class="flex flex-col gap-0.5">
    <!-- 并发槽位 -->
    <CapacityBadge
      :color-class="concurrencyClass"
      :tooltip="egressCapacityTooltip"
      :current="currentConcurrency"
      :max="effectiveCapacity"
    >
      <svg class="h-2.5 w-2.5" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2">
        <path stroke-linecap="round" stroke-linejoin="round" d="M3.75 6A2.25 2.25 0 016 3.75h2.25A2.25 2.25 0 0110.5 6v2.25a2.25 2.25 0 01-2.25 2.25H6a2.25 2.25 0 01-2.25-2.25V6zM3.75 15.75A2.25 2.25 0 016 13.5h2.25a2.25 2.25 0 012.25 2.25V18a2.25 2.25 0 01-2.25 2.25H6A2.25 2.25 0 013.75 18v-2.25zM13.5 6a2.25 2.25 0 012.25-2.25H18A2.25 2.25 0 0120.25 6v2.25A2.25 2.25 0 0118 10.5h-2.25a2.25 2.25 0 01-2.25-2.25V6zM13.5 15.75a2.25 2.25 0 012.25-2.25H18a2.25 2.25 0 012.25 2.25V18A2.25 2.25 0 0118 20.25h-2.25A2.25 2.25 0 0113.5 18v-2.25z" />
      </svg>
    </CapacityBadge>

    <HelpTooltip v-if="stats" trigger="click" width-class="w-72 max-w-[calc(100vw-2rem)]">
      <template #trigger>
        <button
          type="button"
          class="flex min-h-6 items-center gap-2 whitespace-nowrap rounded text-[11px] tabular-nums text-gray-600 hover:text-primary-700 focus-visible:outline focus-visible:outline-2 focus-visible:outline-primary-500 dark:text-gray-300 dark:hover:text-primary-300"
          :aria-label="t('admin.accounts.concurrencyStats.details', { last: stats.last?.current ?? '—', value: stats.recommended ?? '—' })"
          data-testid="concurrency-observation"
        >
          <span>{{ t('admin.accounts.concurrencyStats.last') }} <strong>{{ stats.last?.current ?? '—' }}</strong></span>
          <span>{{ t('admin.accounts.concurrencyStats.advice') }} <strong>{{ stats.recommended ?? '—' }}</strong></span>
          <Icon name="infoCircle" size="xs" aria-hidden="true" />
        </button>
      </template>
      <div class="max-h-[calc(100dvh-3rem)] space-y-2 overflow-y-auto whitespace-normal tabular-nums">
        <p class="pr-5 font-semibold">{{ t('admin.accounts.concurrencyStats.title') }}</p>
        <p>{{ t('admin.accounts.concurrencyStats.summary', { peak: stats.peak, limits: stats.limits, samples: stats.samples }) }}</p>
        <div v-if="stats.last" class="space-y-0.5 border-t border-white/20 pt-2">
          <p>{{ t('admin.accounts.concurrencyStats.when', { time: new Date(stats.last.at_ms).toLocaleString() }) }}</p>
          <p class="break-all">
            {{ t(`admin.accounts.concurrencyStats.${stats.last.reason}`) }}
            <span v-if="stats.last.probe"> · {{ t('admin.accounts.concurrencyStats.probe') }}</span>
            <span v-if="stats.last.model"> · {{ stats.last.model }}</span>
          </p>
          <p>{{ t('admin.accounts.concurrencyStats.loads', { start: stats.last.start || '—', current: stats.last.current, average: stats.average.toFixed(1) }) }}</p>
          <p>{{ t('admin.accounts.concurrencyStats.recent', { peak: stats.last.peak_10s, starts: stats.last.starts_60s }) }}</p>
          <p v-if="stats.last.retry_after_ms">{{ t('admin.accounts.concurrencyStats.retry', { seconds: Math.ceil(stats.last.retry_after_ms / 1000) }) }}</p>
        </div>
        <p v-else>{{ t('admin.accounts.concurrencyStats.noLimit') }}</p>
        <div class="space-y-1 border-t border-white/20 pt-2">
          <p class="font-medium">{{ stats.recommended
            ? t('admin.accounts.concurrencyStats.evidence', { value: stats.recommended, samples: stats.recommended_samples, limits: stats.recommended_limits })
            : t('admin.accounts.concurrencyStats.pending') }}</p>
          <p class="text-gray-300">{{ t('admin.accounts.concurrencyStats.rule') }}</p>
        </div>
      </div>
    </HelpTooltip>

    <span
      v-if="account.egress_summary"
      class="whitespace-nowrap text-[10px] leading-tight text-gray-500 dark:text-gray-400"
      data-testid="egress-capacity-formula"
    >
      {{ egressCapacityFormula }}
    </span>

    <div v-if="egressBreakdown.length > 0" class="flex min-w-[8.5rem] max-w-[10.5rem] flex-col gap-0.5" data-testid="egress-capacity-breakdown">
      <span
        v-for="binding in egressBreakdown"
        :key="binding.route_id"
        class="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-2 whitespace-nowrap text-[10px] leading-tight text-gray-500 dark:text-gray-400"
        :title="[binding.name, maskIPAddress(binding.observed_ip)].filter(Boolean).join(' · ') || String(binding.route_id)"
      >
        <span class="truncate font-mono">{{ maskIPAddress(binding.observed_ip) || binding.name || `#${binding.route_id}` }}</span>
        <span class="font-mono font-medium">{{ binding.current_concurrency ?? '--' }}/{{ concurrencyPerEgress }}</span>
      </span>
    </div>

    <!-- 5h窗口费用限制 -->
    <CapacityBadge v-if="showWindowCost" :color-class="windowCostClass" :tooltip="windowCostTooltip" :current="'$' + formatCost(currentWindowCost)" :max="'$' + formatCost(account.window_cost_limit)">
      <svg class="h-2.5 w-2.5" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2">
        <path stroke-linecap="round" stroke-linejoin="round" d="M12 6v12m-3-2.818l.879.659c1.171.879 3.07.879 4.242 0 1.172-.879 1.172-2.303 0-3.182C13.536 12.219 12.768 12 12 12c-.725 0-1.45-.22-2.003-.659-1.106-.879-1.106-2.303 0-3.182s2.9-.879 4.006 0l.415.33M21 12a9 9 0 11-18 0 9 9 0 0118 0z" />
      </svg>
    </CapacityBadge>

    <!-- 会话数量限制 -->
    <CapacityBadge v-if="showSessionLimit" :color-class="sessionLimitClass" :tooltip="sessionLimitTooltip" :current="activeSessions" :max="account.max_sessions!">
      <svg class="h-2.5 w-2.5" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2">
        <path stroke-linecap="round" stroke-linejoin="round" d="M15 19.128a9.38 9.38 0 002.625.372 9.337 9.337 0 004.121-.952 4.125 4.125 0 00-7.533-2.493M15 19.128v-.003c0-1.113-.285-2.16-.786-3.07M15 19.128v.106A12.318 12.318 0 018.624 21c-2.331 0-4.512-.645-6.374-1.766l-.001-.109a6.375 6.375 0 0111.964-3.07M12 6.375a3.375 3.375 0 11-6.75 0 3.375 3.375 0 016.75 0zm8.25 2.25a2.625 2.625 0 11-5.25 0 2.625 2.625 0 015.25 0z" />
      </svg>
    </CapacityBadge>

    <!-- RPM 限制 -->
    <CapacityBadge v-if="showRpmLimit" :color-class="rpmClass" :tooltip="rpmTooltip" :current="currentRPM" :max="account.base_rpm!" :suffix="rpmStrategyTag">
      <svg class="h-2.5 w-2.5" fill="none" viewBox="0 0 24 24" stroke-width="1.5" stroke="currentColor">
        <path stroke-linecap="round" stroke-linejoin="round" d="M12 6v6h4.5m4.5 0a9 9 0 1 1-18 0 9 9 0 0 1 18 0Z" />
      </svg>
    </CapacityBadge>

    <!-- API Key 账号配额限制 -->
    <QuotaBadge v-if="showDailyQuota" :used="account.quota_daily_used ?? 0" :limit="account.quota_daily_limit!" label="D" />
    <QuotaBadge v-if="showWeeklyQuota" :used="account.quota_weekly_used ?? 0" :limit="account.quota_weekly_limit!" label="W" />
    <QuotaBadge v-if="showTotalQuota" :used="account.quota_used ?? 0" :limit="account.quota_limit!" />
  </div>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'
import type { Account } from '@/types'
import { supportsAccountQuota } from '@/utils/accountQuota'
import Icon from '@/components/icons/Icon.vue'
import HelpTooltip from '@/components/common/HelpTooltip.vue'
import CapacityBadge from '@/components/account/CapacityBadge.vue'
import QuotaBadge from '@/components/account/QuotaBadge.vue'
import { maskIPAddress } from '@/utils/formatters'

const props = defineProps<{
  account: Account
}>()

const { t } = useI18n()

// ====== 并发 ======
const stats = computed(() => props.account.openai_concurrency)
const effectiveCapacity = computed(() =>
  props.account.egress_summary?.effective_capacity ?? props.account.concurrency
)
const concurrencyPerEgress = computed(() =>
  props.account.egress_summary?.concurrency_per_egress
  ?? props.account.egress_pool?.concurrency_per_egress
  ?? props.account.concurrency
)
const currentConcurrency = computed(() =>
  props.account.egress_summary?.current_concurrency ?? props.account.current_concurrency ?? 0
)
const egressBreakdown = computed(() =>
  props.account.egress_summary?.bindings
  ?? props.account.egress_summary?.route_usage
  ?? props.account.egress_summary?.breakdown
  ?? []
)
const egressCapacityFormula = computed(() => {
  const summary = props.account.egress_summary
  if (!summary) return ''
  return t('admin.accounts.egressPool.capacityFormula', {
    eligible: summary.eligible_route_count,
    perEgress: summary.concurrency_per_egress,
    capacity: summary.effective_capacity
  })
})
const egressCapacityTooltip = computed(() => {
  const summary = props.account.egress_summary
  if (!summary) return ''
  const degraded = summary.degraded_route_count
    ?? Math.max(0, summary.configured_route_count - summary.eligible_route_count)
  return [
    egressCapacityFormula.value,
    t('admin.accounts.egressPool.capacityDetail', {
      configured: summary.configured_route_count,
      eligible: summary.eligible_route_count,
      degraded
    })
  ].join('\n')
})

const concurrencyClass = computed(() => {
  const current = currentConcurrency.value
  const max = effectiveCapacity.value
  if (current >= max) return 'bg-red-100 text-red-700 dark:bg-red-900/30 dark:text-red-400'
  if (current > 0) return 'bg-yellow-100 text-yellow-700 dark:bg-yellow-900/30 dark:text-yellow-400'
  return 'bg-gray-100 text-gray-600 dark:bg-gray-800 dark:text-gray-400'
})

// ====== 窗口费用 ======
const isAnthropicOAuthOrSetupToken = computed(() =>
  props.account.platform === 'anthropic' &&
  (props.account.type === 'oauth' || props.account.type === 'setup-token')
)

const showWindowCost = computed(() =>
  isAnthropicOAuthOrSetupToken.value &&
  props.account.window_cost_limit != null &&
  props.account.window_cost_limit > 0
)

const currentWindowCost = computed(() => props.account.current_window_cost ?? 0)

const windowCostClass = computed(() => {
  if (!showWindowCost.value) return ''
  const current = currentWindowCost.value
  const limit = props.account.window_cost_limit || 0
  const reserve = props.account.window_cost_sticky_reserve || 10
  if (current >= limit + reserve) return 'bg-red-100 text-red-700 dark:bg-red-900/30 dark:text-red-400'
  if (current >= limit) return 'bg-orange-100 text-orange-700 dark:bg-orange-900/30 dark:text-orange-400'
  if (current >= limit * 0.8) return 'bg-yellow-100 text-yellow-700 dark:bg-yellow-900/30 dark:text-yellow-400'
  return 'bg-emerald-100 text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-400'
})

const windowCostTooltip = computed(() => {
  if (!showWindowCost.value) return ''
  const current = currentWindowCost.value
  const limit = props.account.window_cost_limit || 0
  const reserve = props.account.window_cost_sticky_reserve || 10
  if (current >= limit + reserve) return t('admin.accounts.capacity.windowCost.blocked')
  if (current >= limit) return t('admin.accounts.capacity.windowCost.stickyOnly')
  return t('admin.accounts.capacity.windowCost.normal')
})

// ====== 会话限制 ======
const showSessionLimit = computed(() =>
  isAnthropicOAuthOrSetupToken.value &&
  props.account.max_sessions != null &&
  props.account.max_sessions > 0
)

const activeSessions = computed(() => props.account.active_sessions ?? 0)

const sessionLimitClass = computed(() => {
  if (!showSessionLimit.value) return ''
  const current = activeSessions.value
  const max = props.account.max_sessions || 0
  if (current >= max) return 'bg-red-100 text-red-700 dark:bg-red-900/30 dark:text-red-400'
  if (current >= max * 0.8) return 'bg-yellow-100 text-yellow-700 dark:bg-yellow-900/30 dark:text-yellow-400'
  return 'bg-emerald-100 text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-400'
})

const sessionLimitTooltip = computed(() => {
  if (!showSessionLimit.value) return ''
  const current = activeSessions.value
  const max = props.account.max_sessions || 0
  const idle = props.account.session_idle_timeout_minutes || 5
  if (current >= max) return t('admin.accounts.capacity.sessions.full', { idle })
  return t('admin.accounts.capacity.sessions.normal', { idle })
})

// ====== RPM ======
const showRpmLimit = computed(() =>
  isAnthropicOAuthOrSetupToken.value &&
  props.account.base_rpm != null &&
  props.account.base_rpm > 0
)

const currentRPM = computed(() => props.account.current_rpm ?? 0)
const rpmStrategy = computed(() => props.account.rpm_strategy || 'tiered')
const rpmStrategyTag = computed(() => rpmStrategy.value === 'sticky_exempt' ? '[S]' : '[T]')

const rpmBuffer = computed(() => {
  const base = props.account.base_rpm || 0
  return props.account.rpm_sticky_buffer ?? (base > 0 ? Math.max(1, Math.floor(base / 5)) : 0)
})

const rpmClass = computed(() => {
  if (!showRpmLimit.value) return ''
  const current = currentRPM.value
  const base = props.account.base_rpm ?? 0
  const buffer = rpmBuffer.value
  if (rpmStrategy.value === 'tiered') {
    if (current >= base + buffer) return 'bg-red-100 text-red-700 dark:bg-red-900/30 dark:text-red-400'
    if (current >= base) return 'bg-orange-100 text-orange-700 dark:bg-orange-900/30 dark:text-orange-400'
  } else {
    if (current >= base) return 'bg-orange-100 text-orange-700 dark:bg-orange-900/30 dark:text-orange-400'
  }
  if (current >= base * 0.8) return 'bg-yellow-100 text-yellow-700 dark:bg-yellow-900/30 dark:text-yellow-400'
  return 'bg-emerald-100 text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-400'
})

const rpmTooltip = computed(() => {
  if (!showRpmLimit.value) return ''
  const current = currentRPM.value
  const base = props.account.base_rpm ?? 0
  const buffer = rpmBuffer.value
  if (rpmStrategy.value === 'tiered') {
    if (current >= base + buffer) return t('admin.accounts.capacity.rpm.tieredBlocked', { buffer })
    if (current >= base) return t('admin.accounts.capacity.rpm.tieredStickyOnly', { buffer })
    if (current >= base * 0.8) return t('admin.accounts.capacity.rpm.tieredWarning')
    return t('admin.accounts.capacity.rpm.tieredNormal')
  } else {
    if (current >= base) return t('admin.accounts.capacity.rpm.stickyExemptOver')
    if (current >= base * 0.8) return t('admin.accounts.capacity.rpm.stickyExemptWarning')
    return t('admin.accounts.capacity.rpm.stickyExemptNormal')
  }
})

// 格式化费用显示
const formatCost = (value: number | null | undefined) => {
  if (value === null || value === undefined) return '0'
  return value.toFixed(2)
}

// ====== 配额 ======
const isQuotaEligible = computed(() => supportsAccountQuota(props.account.type))

const showDailyQuota = computed(() =>
  isQuotaEligible.value && props.account.quota_daily_limit != null && props.account.quota_daily_limit > 0
)
const showWeeklyQuota = computed(() =>
  isQuotaEligible.value && props.account.quota_weekly_limit != null && props.account.quota_weekly_limit > 0
)
const showTotalQuota = computed(() =>
  isQuotaEligible.value && props.account.quota_limit != null && props.account.quota_limit > 0
)
</script>
