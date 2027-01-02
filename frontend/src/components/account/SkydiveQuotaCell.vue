<template>
  <div
    class="mt-1 max-w-[240px] whitespace-normal border-t border-gray-200 pt-1 text-[11px] leading-4 tabular-nums text-gray-600 dark:border-dark-700 dark:text-gray-300"
    :aria-busy="loading"
  >
    <div class="flex flex-wrap items-center gap-x-1.5">
      <span class="font-semibold text-gray-800 dark:text-gray-100">Skydive</span>
      <span
        v-if="remaining != null"
        class="rounded bg-indigo-50 px-1 text-[10px] text-indigo-700 dark:bg-indigo-900/40 dark:text-indigo-200"
      >{{ label(data.is_trial == null ? 'unspecified' : data.is_trial ? 'trial' : 'shared') }}</span>
      <span
        role="status"
        :class="status === 'exhausted' ? 'font-medium text-red-600 dark:text-red-400' : ''"
      >{{ status === 'ok' ? label('remaining', { value: percent }) : label(status) }}</span>
      <button
        v-if="snapshot.binding"
        type="button"
        class="ml-auto inline-flex h-6 w-6 shrink-0 items-center justify-center rounded text-blue-600 hover:bg-blue-50 focus-visible:outline focus-visible:outline-blue-500 disabled:cursor-not-allowed disabled:opacity-50 dark:text-blue-400 dark:hover:bg-blue-900/30"
        :title="label('refresh')"
        :aria-label="label('refresh')"
        :disabled="loading || retry > 0"
        @click.stop="refresh"
      >
        <Icon name="refresh" size="xs" aria-hidden="true" :class="{ 'motion-safe:animate-spin': loading }" />
      </button>
    </div>
    <div v-if="remaining != null" class="flex min-h-4 flex-wrap items-center gap-x-2">
      <div
        role="progressbar"
        :aria-label="label('progress')"
        :aria-valuenow="remaining"
        :aria-valuetext="percent"
        class="h-1.5 w-24 max-w-full overflow-hidden rounded-full bg-gray-200 dark:bg-gray-700"
      >
        <div
          class="h-full rounded-full"
          :class="remaining <= 20 ? 'bg-red-500' : remaining <= 50 ? 'bg-amber-500' : 'bg-emerald-500'"
          :style="{ width: remaining + '%' }"
        />
      </div>
      <span v-if="status !== 'ok'">{{ label('remaining', { value: percent }) }}</span>
      <span v-else-if="minutes != null">{{ label('minutes', { n: minutes }) }}</span>
    </div>
    <div v-if="retry > 0" class="text-amber-700 dark:text-amber-300">{{ label('retry', { time: duration(retry) }) }}</div>
    <div v-if="resetAt" class="mt-0.5 flex flex-wrap gap-x-1">
      <span>{{ label('resetIn', { time: duration(resetAt - now) }) }} ·</span>
      <time :datetime="iso(resetAt)">{{ localTime(resetAt) }}</time>
    </div>
    <div v-else-if="remaining != null && data.will_reset === false">{{ label('noReset') }}</div>
    <div v-if="data.checked_at && validDate(data.checked_at) && !loading" class="text-[10px] text-gray-500 dark:text-gray-400">
      {{ label('checked') }} <time :datetime="iso(data.checked_at)">{{ localTime(data.checked_at, true) }}</time>
    </div>
  </div>
</template>

<script lang="ts">
const useQuotaClock = createSharedComposable(() => useTimestamp({ interval: 1000 }))
</script>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { createSharedComposable, useTimestamp } from '@vueuse/core'
import { useI18n } from 'vue-i18n'
import { refreshSkydiveQuota } from '@/api/admin/accounts'
import Icon from '@/components/icons/Icon.vue'
import type { SkydiveQuota } from '@/types'

const props = defineProps<{ accountId: number; snapshot: SkydiveQuota & { binding: string } }>()
const { t, locale } = useI18n()
const label = (key: string, params: Record<string, string | number> = {}) => t('admin.accounts.skydiveQuota.' + key, params)
const clock = useQuotaClock()
const now = computed(() => Math.floor(clock.value / 1000))
const data = ref<SkydiveQuota>(props.snapshot)
const loading = ref(false)
let generation = 0

watch([() => props.accountId, () => props.snapshot.binding], () => {
  generation++
  loading.value = false
  data.value = props.snapshot
})
watch(() => props.snapshot, snapshot => {
  if ((snapshot.checked_at ?? 0) > (data.value.checked_at ?? 0)) data.value = snapshot
})

async function refresh() {
  if (!props.snapshot.binding || loading.value || retry.value > 0) return
  const request = ++generation
  loading.value = true
  try {
    const result = await refreshSkydiveQuota(props.accountId, props.snapshot.binding)
    if (request !== generation) return
    if (!result?.status || !result.checked_at) {
      data.value = { status: 'unknown', checked_at: Math.floor(Date.now() / 1000) }
    } else if (result.checked_at >= (data.value.checked_at ?? 0)) {
      data.value = result
    }
  } catch (error) {
    if (request !== generation) return
    const code = (error as { status?: number })?.status
    const status = code === 409 ? 'unavailable' : code === 403 ? 'forbidden' : 'failed'
    data.value = { status, checked_at: Math.floor(Date.now() / 1000) }
  } finally {
    if (request === generation) loading.value = false
  }
}

const retry = computed(() => (data.value.retry_at ?? 0) - now.value)
const status = computed(() => {
  if (loading.value) return 'loading'
  const q = data.value
  if (!props.snapshot.binding) return 'unavailable'
  if (!q.status) return 'empty'
  if ([q.checked_at, q.reset_at].some(at => at != null && !validDate(at))) return 'unknown'
  if ([q.expires_at, q.reset_at, q.trial_ends_at].some(at => at != null && at <= now.value)) return 'expired'
  if (q.status === 'ok' || q.status === 'exhausted') {
    const value = q.remaining_percent
    if (!q.checked_at || !q.expires_at || value == null || !Number.isFinite(value) || value < 0 || value > 100 ||
      (value === 0) !== (q.status === 'exhausted')) return 'unknown'
  }
  return q.status
})
const remaining = computed(() => status.value === 'ok' || status.value === 'exhausted' ? data.value.remaining_percent : null)
const percent = computed(() => {
  const value = remaining.value
  if (value == null) return ''
  if (value > 0 && value < 0.1) return '<0.1%'
  if (value < 100 && value > 99.9) return '>99.9%'
  return Number(value.toFixed(1)) + '%'
})
const minutes = computed(() => {
  const q = data.value
  if (!q.is_trial || !q.trial_ends_at || !q.reset_at || !q.trial_minutes || q.trial_minutes < 0 || q.trial_minutes > 60) return null
  return q.trial_minutes < 0.1 ? '<0.1' : Number(q.trial_minutes.toFixed(1))
})
const resetAt = computed(() => {
  const q = data.value
  if (remaining.value == null || !q.reset_at || q.will_reset === false || (q.trial_ends_at && q.reset_at >= q.trial_ends_at)) return null
  return q.reset_at
})

const validDate = (seconds: number) => Number.isInteger(seconds) && seconds > 0 && seconds <= 253402300799
const iso = (seconds: number) => new Date(seconds * 1000).toISOString()
const localTime = (seconds: number, showSeconds = false) => new Date(seconds * 1000).toLocaleString(locale.value, {
  year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit',
  second: showSeconds ? '2-digit' : undefined, hourCycle: 'h23'
})
function duration(seconds: number) {
  const part = (key: string, n: number) => label(key, { n })
  if (seconds >= 86400) return part('day', Math.floor(seconds / 86400)) + ' ' + part('hour', Math.floor(seconds / 3600) % 24)
  if (seconds >= 3600) return part('hour', Math.floor(seconds / 3600)) + ' ' + part('minute', Math.floor(seconds / 60) % 60)
  if (seconds >= 60) return part('minute', Math.ceil(seconds / 60))
  return part('second', seconds)
}
</script>
