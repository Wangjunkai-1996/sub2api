<template>
  <BaseDialog :show="true" :title="t(k + 'stats')" width="extra-wide" @close="$emit('close')">
    <div class="space-y-4 text-sm tabular-nums">
      <div class="flex flex-wrap items-center gap-3">
        <select v-model.number="hours" class="input w-auto" :aria-label="t(k + 'window')">
          <option v-for="h in [1,6,24,168]" :key="h" :value="h">{{ t(k + 'hours', { n: h }) }}</option>
        </select>
        <select v-model="model" class="input min-w-0 max-w-full sm:w-auto" :aria-label="t(k + 'model')">
          <option value="">{{ t(k + 'allModels') }}</option>
          <option v-for="m in models" :key="m">{{ m }}</option>
        </select>
        <button type="button" class="btn btn-secondary" :disabled="loading" @click="load">{{ t(k + 'reload') }}</button>
      </div>
      <p v-if="loading" role="status">{{ t('common.loading') }}</p>
      <p v-else-if="error" role="alert">{{ t(k + 'requestError') }}</p>
      <template v-else-if="data">
        <p v-if="data.alerts?.length" role="alert" class="text-amber-700 dark:text-amber-300">
          {{ t(k + 'alert', { groups: data.alerts.map(id => id || t(k + 'defaultPool')).join(', ') }) }}
        </p>
        <div class="flex flex-wrap gap-x-5 gap-y-2">
          <span>{{ t(k + 'current') }}</span>
          <span v-for="s in statuses" :key="s">{{ t(k + s) }} <strong>{{ data.counts[s] }}</strong></span>
        </div>
        <p class="text-xs text-gray-600 dark:text-dark-300">{{ t(k + 'coverage') }}</p>
        <p v-if="!data.exits.length">{{ t(k + 'empty') }}</p>
        <template v-else>
          <div class="h-44">
            <Line :data="chart" :options="options" :aria-label="t(k + 'trend')" />
          </div>
          <div class="max-h-[42vh] overflow-auto">
            <table class="w-full whitespace-nowrap text-right">
              <thead class="sticky top-0 bg-white dark:bg-dark-800">
                <tr>
                  <th class="py-2 text-left">{{ t(k + 'exit') }}</th>
                  <th v-for="s in columns" :key="s" class="px-2">
                    <button v-if="s === 'degraded' || s === 'ratio'" type="button" class="underline" @click="sort(s)">
                      {{ t(k + s) }} {{ order === s ? (desc ? '↓' : '↑') : '' }}
                    </button>
                    <template v-else>{{ t(k + s) }}</template>
                  </th>
                  <th>{{ t(k + 'status') }}</th>
                </tr>
              </thead>
              <tbody class="divide-y divide-gray-100 dark:divide-dark-700">
                <tr v-for="row in rows" :key="row.exit">
                  <td class="py-3 text-left">
                    <button type="button" class="text-primary-700 hover:underline dark:text-primary-300"
                      @click="$emit('filter', row.exit, hours, model)">
                      {{ row.exit === 'direct' ? t(k + 'direct') : [row.name, row.exit].filter(Boolean).join(' · ') }}
                    </button>
                  </td>
                  <td v-for="s in columns" :key="s" class="px-2">{{ s === 'ratio' ? row.ratio.toFixed(1) + '%' : row[s] }}</td>
                  <td :class="row.total >= 5 && row.ratio >= 30 ? 'text-red-600 dark:text-red-300' : ''">
                    {{ t(k + (row.total < 5 ? 'few' : row.ratio >= 30 ? 'high' : row.ratio >= 10 ? 'watch' : 'normal')) }}
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </template>
      </template>
    </div>
  </BaseDialog>
</template>
<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import { Chart, CategoryScale, LinearScale, PointElement, LineElement, Tooltip, Legend, type ChartOptions } from 'chart.js'
import { Line } from 'vue-chartjs'
import BaseDialog from '@/components/common/BaseDialog.vue'
import { candyAPI, type CandyStats } from '@/api/admin/candy'

Chart.register(CategoryScale, LinearScale, PointElement, LineElement, Tooltip, Legend)
defineEmits<{ close: []; filter: [exit: string, hours: number, model: string] }>()
const { t } = useI18n()
const k = 'admin.accounts.candy.'
const statuses = ['total', 'normal', 'suspect', 'degraded', 'recovering', 'error', 'unknown'] as const
const columns = ['total', 'normal', 'suspect', 'degraded', 'recovering', 'ratio'] as const
const hours = ref(24)
const model = ref('')
const data = ref<CandyStats>()
const loading = ref(false)
const error = ref(false)
const models = computed(() => [...new Set([...(data.value?.models ?? []), model.value].filter(Boolean))])
const order = ref<'ratio' | 'degraded'>('ratio')
const desc = ref(true)
function sort(field: typeof order.value) {
  desc.value = order.value === field ? !desc.value : true
  order.value = field
}
const rows = computed(() => (data.value?.exits ?? []).map(row => ({ ...row, ratio: 100 * row.degraded / row.total }))
  .sort((a, b) => (b[order.value] - a[order.value]) * (desc.value ? 1 : -1)))
const dark = document.documentElement.classList.contains('dark')
const color = dark ? '#e5e7eb' : '#374151'
const grid = { color: dark ? '#475569' : '#e5e7eb' }
const options: ChartOptions<'line'> = {
  responsive: true, maintainAspectRatio: false, animation: false,
  plugins: { legend: { labels: { color } } },
  scales: {
    y: { min: 0, max: 100, ticks: { color }, grid },
    x: { ticks: { maxTicksLimit: 6, color }, grid }
  }
}
const chart = computed(() => ({
  labels: data.value?.hours.map(h => new Date(h.at * 1000).toLocaleString(undefined, { day: 'numeric', month: 'numeric', hour: '2-digit', minute: '2-digit' })),
  datasets: [{ label: t(k + 'trend'), borderColor: dark ? '#fbbf24' : '#b45309', pointRadius: hours.value > 24 ? 1 : 3,
    data: (data.value?.hours ?? []).map(h => h.total ? +(100 * h.degraded / h.total).toFixed(1) : null) }]
}))
let version = 0
async function load() {
  const current = ++version
  loading.value = true
  error.value = false
  try {
    const result = await candyAPI.stats(hours.value, model.value)
    if (version === current) data.value = result
  } catch { if (version === current) error.value = true }
  finally { if (version === current) loading.value = false }
}
watch([hours, model], load, { immediate: true })
</script>
