<template>
  <button type="button" class="mt-1 block w-[218px] rounded text-left text-xs tabular-nums text-gray-600 hover:bg-gray-100 focus-visible:outline-primary-500 dark:text-dark-300 dark:hover:bg-dark-700"
    :aria-label="[name, t('admin.accounts.candy.title'), status, rate, timing, plusHold].filter(Boolean).join(' · ')" @click.stop="$emit('open')">
    <span class="flex items-center justify-between gap-1">
      <span>{{ t('admin.accounts.candy.short') }}</span>
      <span class="font-medium" :class="state?.review_pending ? 'text-amber-700 dark:text-amber-300' : color" :title="t('admin.accounts.candy.accountStatus')">{{ status }}</span>
      <span :title="t('admin.accounts.candy.hint')">{{ rate }} ({{ valid.length }})</span>
    </span>
    <span class="my-1 grid h-3 grid-cols-[repeat(60,1fr)] items-end" role="group" :aria-label="t('admin.accounts.candy.hint')">
      <span v-for="n in 60 - valid.length" :key="-n" class="mr-px h-1 rounded-sm bg-gray-200 dark:bg-dark-600" />
      <span v-for="(bar, i) in bars" :key="i" class="mr-px rounded-sm" role="img"
        :class="bar.color" :aria-label="bar.title" :title="bar.title" />
    </span>
    <span v-if="state" class="flex justify-between gap-1 text-[11px]">
      <span>{{ streak }}</span>
      <span :title="state.last_at ? new Date(state.last_at * 1000).toLocaleString() : ''">{{ timing }}</span>
    </span>
    <span v-if="plusHold" class="block text-amber-700 dark:text-amber-300">{{ plusHold }}</span>
    <span v-if="state?.protection" class="text-amber-700 dark:text-amber-300">
      {{ t('admin.accounts.candy.' + state.protection) }} · {{ elapsed(state.protected_at) }}
    </span>
  </button>
</template>

<script lang="ts">
const useCandyTime = createSharedComposable(() => useTimestamp({ interval: 1000 }))
</script>
<script setup lang="ts">
import { computed } from 'vue'
import { createSharedComposable, useTimestamp } from '@vueuse/core'
import { useI18n } from 'vue-i18n'
import type { CandyCheck, CandyState } from '@/types'
import { candyResult } from './candyResult'

const props = defineProps<{ checks: CandyCheck[]; name: string; state?: CandyState; now?: number }>()
defineEmits<{ open: [] }>()
const { t } = useI18n()
const clock = useCandyTime()
const now = computed(() => (props.now ?? clock.value) / 1000)
const valid = computed(() => props.checks.filter(c => ['passed', 'calculation', 'format'].includes(c.status)).slice(-60))
const rate = computed(() => valid.value.length ? (100 * valid.value.filter(c => c.status === 'passed').length / valid.value.length).toFixed(1) + '%' : '—')
const key = computed(() => (props.state?.failures ?? 0) >= 3 ? 'error' : props.state?.status ?? 'unknown')
const status = computed(() => t('admin.accounts.candy.' + (props.state?.review_pending ? 'reviewPending' : key.value)))
const plusHold = computed(() => props.state?.plus_held_at && !props.state.review_pending ? t('admin.accounts.candy.plusHold') : '')
const color = computed(() => ({
  normal: 'text-emerald-700 dark:text-emerald-300', suspect: 'text-amber-700 dark:text-amber-300',
  degraded: 'text-red-700 dark:text-red-300', recovering: 'text-blue-700 dark:text-blue-300',
  error: 'text-orange-700 dark:text-orange-300', unknown: ''
})[key.value])
const streak = computed(() => {
  const s = props.state
  if (!s || s.idle) return t('admin.accounts.candy.idle')
  if (s.status === 'recovering') return t('admin.accounts.candy.progress', { n: s.passed, total: s.recovery_target })
  if (s.failures) return t('admin.accounts.candy.errors', { n: s.failures })
  if (!s.passed && !s.wrong) return '—'
  return t('admin.accounts.candy.' + (s.wrong ? 'wrongStreak' : 'passStreak'), { n: s.wrong || s.passed })
})
const elapsed = (at?: number) => at ? t('admin.accounts.candy.minutes', { n: Math.max(0, Math.floor((now.value - at) / 60)) }) : '—'
const timing = computed(() => {
  const s = props.state
  if (s?.auto_stopped) return t('admin.accounts.candy.stopped')
  if (s?.next_at && (s.review_pending || s.status !== 'normal' || s.failures)) {
    const n = Math.ceil(s.next_at - now.value)
    if (n >= 120) return t('admin.accounts.candy.retryMinutes', { n: Math.ceil(n / 60) })
    return n > 0 ? t('admin.accounts.candy.retryIn', { n }) : t('admin.accounts.candy.due')
  }
  return s?.last_at ? t('admin.accounts.candy.ago', { time: elapsed(s.last_at) }) : '—'
})
const bars = computed(() => valid.value.map(c => {
  const result = candyResult(c)
  const title = [
    new Date(c.at * 1000).toLocaleString(), c.model, t('admin.accounts.candy.' + result.label),
    c.preview || c.answer, result.hint && t('admin.accounts.candy.' + result.hint),
    c.duration_ms && c.duration_ms + ' ms'
  ].filter(Boolean).join(' · ')
  return { color: result.bar, title }
}))
</script>
