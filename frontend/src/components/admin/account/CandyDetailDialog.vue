<template>
  <BaseDialog :show="true" :title="t(k + 'title') + ' · ' + name" width="wide" @close="$emit('close')">
    <p v-if="error" role="alert" class="mb-3 text-sm text-red-600 dark:text-red-300">
      {{ error }}
      <button class="underline" type="button" :disabled="busy" @click="load()">{{ t(k + 'reload') }}</button>
    </p>
    <p v-if="busy" role="status">{{ t('common.loading') }}</p>
    <div v-if="data && state" class="space-y-4 whitespace-normal text-sm tabular-nums">
      <dl class="grid grid-cols-2 gap-x-4 gap-y-3 sm:grid-cols-3">
        <div v-for="[label, value] in metrics" :key="label">
          <dt class="text-xs text-gray-600 dark:text-dark-300">{{ t(k + label) }}</dt>
          <dd class="break-words font-medium">{{ value }}</dd>
        </div>
      </dl>
      <p v-if="state.auto_stopped" class="text-sm text-gray-600 dark:text-dark-300">{{ t(k + 'stoppedHint') }}</p>
      <p v-else-if="data.paused" class="text-sm text-gray-600 dark:text-dark-300">{{ t(k + 'diagnosticHint') }}</p>
      <p v-if="state.review_pending" role="status" class="text-amber-700 dark:text-amber-300">{{ t(k + 'reviewPending') }}</p>
      <p v-else-if="state.plus_held_at" role="status" class="text-amber-700 dark:text-amber-300">{{ t(k + 'plusHold') }}</p>
      <p v-if="state.failures >= 3" role="status" class="text-amber-700 dark:text-amber-300">{{ t(k + 'errors', { n: state.failures }) }}</p>
      <div class="flex flex-wrap gap-3 border-b border-gray-200 dark:border-dark-600">
        <button v-for="item in tabs" :key="item" type="button" :aria-pressed="tab === item" class="border-b-2 py-2"
          :class="tab === item ? 'border-primary-500 text-primary-700 dark:text-primary-300' : 'border-transparent'"
          @click="tab = item">{{ t(k + item) }} ({{ data[item].length }})</button>
      </div>
      <p class="text-xs text-gray-600 dark:text-dark-300">{{ t(k + 'expected') }} · {{ t(k + 'latestFirst') }}</p>
      <div class="max-h-[42vh] divide-y divide-gray-100 overflow-auto dark:divide-dark-700">
        <p v-if="!rows.length">{{ t(k + 'empty') }}</p>
        <div v-for="({ c, result }, i) in rows" :key="i" class="grid gap-x-3 gap-y-1 py-2 sm:grid-cols-[10rem_1fr_auto]">
          <time>{{ date(c.at) }}</time>
          <div class="min-w-0">
            <span v-if="tab === 'changes' && c.previous">{{ t(k + c.previous) }} → {{ t(k + c.state) }} · </span>
            <span class="font-medium" :class="result.text" :title="result.hint && t(k + result.hint)">{{ t(k + result.label) }}</span>
            <span v-if="c.status === 'format' && result.label !== 'format'"> · {{ t(k + 'format') }}</span>
            <span v-if="c.manual"> · {{ t(k + (c.diagnostic ? 'diagnostic' : 'manual')) }}</span>
            <span v-if="c.reason"> · {{ t(k + 'reasons.' + c.reason, { code: c.http_status }) }}</span>
            <pre v-if="c.answer" :class="result.text" :title="result.hint && t(k + result.hint)" class="max-h-32 overflow-auto whitespace-pre-wrap break-words font-sans">{{ c.answer }}</pre>
            <p class="break-all text-xs text-gray-600 dark:text-dark-300">{{ [c.model, exit(c)].filter(Boolean).join(' · ') }}</p>
          </div>
          <span>{{ c.duration_ms ? c.duration_ms + ' ms' : '—' }}</span>
        </div>
      </div>
    </div>
    <template #footer>
      <div class="flex flex-wrap justify-end gap-2">
        <button v-if="state?.protection || state?.plus_held_at" type="button" class="btn btn-secondary" :disabled="busy" @click="release">{{ t(k + 'release') }}</button>
        <button type="button" class="btn btn-primary" :disabled="busy || !data" @click="load(onlyCheck ? 'diagnostic' : 'manual')">
          {{ t(k + (onlyCheck ? 'diagnostic' : 'retest')) }}
        </button>
      </div>
    </template>
  </BaseDialog>
</template>
<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import BaseDialog from '@/components/common/BaseDialog.vue'
import { candyAPI, type CandyDetail } from '@/api/admin/candy'
import type { CandyCheck } from '@/types'
import { candyResult } from './candyResult'

const props = defineProps<{ id: number; name: string }>()
const emit = defineEmits<{ close: []; changed: [] }>()
const { t } = useI18n()
const k = 'admin.accounts.candy.'
const tabs = ['valid', 'events', 'changes'] as const
const tab = ref<typeof tabs[number]>('valid')
const data = ref<CandyDetail>()
const busy = ref(false)
const error = ref('')
const state = computed(() => data.value?.state)
const onlyCheck = computed(() => data.value?.paused || state.value?.auto_stopped)
const rows = computed(() => data.value?.[tab.value].map(c => ({ c, result: candyResult(c) })).reverse() ?? [])
const date = (at?: number) => at ? new Date(at * 1000).toLocaleString(undefined, {
  month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false
}) : '—'
const exit = (c: Pick<CandyCheck, 'exit_name' | 'exit'>) => c.exit_name || (c.exit === 'direct' ? t(k + 'direct') : c.exit)
const metrics = computed(() => {
  const s = state.value
  const valid = data.value?.valid ?? []
  if (!s) return []
  const n = valid.length
  const passed = valid.filter(c => c.status === 'passed').length
  const ms = valid.reduce((sum, c) => sum + (c.duration_ms ?? 0), 0)
  const timed = valid.filter(c => c.duration_ms).length
  return [
    ['accountStatus', t(k + s.status)], ['rate', n ? (100 * passed / n).toFixed(1) + '% (' + passed + '/' + n + ')' : '—'],
    ['average', timed ? Math.round(ms / timed) + ' ms' : '—'],
    ['model', s.model || '—'], ['exit', exit(s) || '—'], ['nextAt', s.auto_stopped ? t(k + 'stopped') : date(s.next_at)],
    ['protection', s.protection ? t(k + s.protection) : '—'],
    ['duration', s.protected_at ? t(k + 'minutes', { n: Math.max(0, Math.floor((Date.now() / 1000 - s.protected_at) / 60)) }) : '—'],
    ['wrongCount', String(s.wrong)]
  ]
})
async function load(op?: 'manual' | 'diagnostic' | 'release') {
  if (busy.value) return
  busy.value = true
  error.value = ''
  try {
    data.value = await candyAPI.detail(props.id, op)
    if (op) {
      tab.value = 'events'
      if (op !== 'diagnostic') emit('changed')
    }
  } catch (e) {
    const { status, reason } = e as { status?: number; reason?: string }
    if (reason === 'CANDY_GROUP_ASSIGNMENT_FAILED') {
      emit('changed')
      await loadAfterGroupFailure()
    } else {
      error.value = t(k + (status === 409 ? 'cooldown' : 'requestError'))
    }
  } finally { busy.value = false }
}
async function loadAfterGroupFailure() {
  error.value = t(k + 'groupAssignmentFailed')
  try {
    data.value = await candyAPI.detail(props.id)
    tab.value = 'events'
  } catch { /* The alert already offers a manual refresh. */ }
}
function release() {
  if (window.confirm(t(k + 'releaseConfirm'))) void load('release')
}
onMounted(() => load())
</script>
