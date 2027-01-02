<template>
  <section class="card" @keydown.enter.prevent>
    <div class="border-b border-gray-100 px-6 py-4 dark:border-dark-700">
      <h2 class="text-lg font-semibold">{{ t(k + 'settings') }}</h2>
      <p class="mt-1 text-sm text-gray-600 dark:text-dark-300">{{ t(k + 'scope') }}</p>
    </div>
    <div class="space-y-5 p-6">
      <p v-if="error" role="alert" class="text-sm text-red-600 dark:text-red-300">
        {{ t(k + error) }}
        <button type="button" class="underline" @click="load()">{{ t(k + 'reload') }}</button>
      </p>
      <p v-if="!form && busy">{{ t('common.loading') }}</p>
      <fieldset v-if="form" :disabled="busy" class="space-y-4 text-sm">
        <label class="flex items-center gap-2"><input v-model="form.enabled" type="checkbox" />{{ t(k + 'enabled') }}</label>
        <div v-if="form.enabled" class="space-y-5">
          <div class="flex flex-wrap gap-4">
            <span class="font-medium">{{ t(k + 'protection') }}</span>
            <label v-for="mode in ['monitor', 'demote', 'isolate']" :key="mode" class="flex items-center gap-2">
              <input v-model="form.mode" type="radio" name="candy-mode" :value="mode" />{{ t(k + 'mode_' + mode) }}
            </label>
          </div>
          <p class="text-gray-600 dark:text-dark-300">{{ t(k + 'hint_' + form.mode) }}</p>
          <div class="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
            <label v-for="[field, min, max] in fields" :key="field" class="space-y-1">
              <span>{{ t(k + field) }}</span>
              <input v-model.number="form[field]" type="number" class="input" :min="min" :max="max"
                :aria-invalid="invalid(field, min, max)" />
              <span v-if="invalid(field, min, max)" class="text-xs text-red-600">{{ min }} – {{ max }}</span>
            </label>
          </div>
          <label class="flex items-center gap-2"><input type="checkbox" v-model="form.burst_guard" />{{ t(k + 'guard') }}</label>
        </div>
        <div v-if="routing" class="space-y-3 border-t border-gray-200 pt-4 dark:border-dark-600">
          <label class="flex items-center gap-2 font-medium">
            <input v-model="routing.enabled" name="candy-group-routing" type="checkbox" />
            {{ t(k + 'routeGroups') }}
          </label>
          <template v-if="routing.enabled">
            <p class="text-gray-600 dark:text-dark-300">{{ t(k + 'routeHelp') }}</p>
            <div class="max-h-80 overflow-auto">
              <table class="w-full table-fixed text-center text-xs [overflow-wrap:anywhere] sm:text-sm">
                <thead class="sticky top-0 bg-gray-50 dark:bg-dark-800">
                  <tr>
                    <th scope="col" class="w-1/3 px-1 py-2 text-left sm:w-2/5">{{ t(k + 'routeTarget') }}</th>
                    <th v-for="col in columns" :key="col.key" scope="col" class="py-2" :class="col.color">
                      {{ t(k + col.key) }}
                      <span class="block font-normal">{{ col.answer || t(k + 'otherNumbers') }}</span>
                    </th>
                  </tr>
                </thead>
                <tbody class="divide-y divide-gray-100 dark:divide-dark-700">
                  <tr v-for="group in options" :key="group.id" class="hover:bg-gray-50 dark:hover:bg-dark-700">
                    <th scope="row" class="break-words px-1 py-2 text-left font-normal" :class="{ 'text-red-700 dark:text-red-300': group.unavailable }">
                      {{ group.name }}
                    </th>
                    <td v-for="col in columns" :key="col.key">
                      <label class="flex min-h-9 cursor-pointer items-center justify-center">
                        <input v-model="routing[col.key]" class="h-4 w-4 accent-primary-700 dark:accent-primary-400" type="checkbox" :value="group.id"
                          :aria-label="group.name + ' · ' + t(k + col.label)"
                          :disabled="group.unavailable && !routing[col.key].includes(group.id)" />
                      </label>
                    </td>
                  </tr>
                </tbody>
              </table>
            </div>
            <p v-if="groupError" role="alert" class="text-red-700 dark:text-red-300">{{ t(k + groupError) }}</p>
          </template>
        </div>
        <button type="button" class="btn btn-primary" :disabled="busy || !valid" @click="save">{{ t(k + 'save') }}</button>
      </fieldset>
    </div>
  </section>
</template>
<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { candyAPI, type CandySettings } from '@/api/admin/candy'
import { useAppStore } from '@/stores/app'
import type { Group } from '@/types'

const props = defineProps<{ groups?: Pick<Group, 'id' | 'name' | 'platform' | 'status'>[] }>()

const { t } = useI18n()
const app = useAppStore()
const k = 'admin.accounts.candy.'
const form = ref<CandySettings>()
const error = ref('')
const routing = computed(() => form.value?.group_routing)
const columns = [
  { key: 'normal', label: 'resultNormal', answer: '21', color: 'text-emerald-700 dark:text-emerald-300' },
  { key: 'suspect', label: 'resultSuspect', answer: '', color: 'text-orange-700 dark:text-orange-300' },
  { key: 'degraded', label: 'resultDegraded', answer: '29', color: 'text-red-700 dark:text-red-300' }
] as const
const selected = computed(() => new Set(columns.flatMap(col => routing.value?.[col.key] ?? [])))
const options = computed(() => {
  const groups = (props.groups ?? []).filter(g => g.platform === 'openai' && g.status === 'active')
    .map(g => ({ id: g.id, name: g.name, unavailable: false }))
  for (const id of selected.value) {
    if (!groups.some(g => g.id === id)) groups.push({ id, name: t(k + 'unavailableGroup', { id }), unavailable: true })
  }
  return groups
})
const groupError = computed(() => {
  if (!routing.value?.enabled) return ''
  if (!options.value.length || options.value.some(g => g.unavailable)) return 'invalidGroups'
  return selected.value.size ? '' : 'selectGroups'
})
const busy = ref(false)
const fields = computed(() => [
  ['wrong', 2, 10], ['recovery', 1, 10], ['normal_minutes', 1, 10],
  ['max_minutes', form.value?.normal_minutes || 1, 25], ['retry_seconds', 10, 120],
  ['degraded_minutes', 1, 10], ['idle_minutes', 30, 1440], ['max_percent', 1, 100],
  ['min_available', 1, 10000]
] as const)
function invalid(field: typeof fields.value[number][0], min: number, max: number) {
  const n = form.value?.[field] ?? 0
  return !Number.isInteger(n) || n < min || n > max
}
const valid = computed(() => !groupError.value && !fields.value.some(([key, min, max]) => invalid(key, min, max)))
async function load(value?: CandySettings) {
  busy.value = true
  error.value = ''
  try {
    const settings = await candyAPI.settings(value)
    if (settings.group_routing) {
      for (const col of columns) settings.group_routing[col.key] ??= []
    }
    form.value = settings
    if (value) app.showSuccess(t(k + 'saved'))
  } catch (e) {
    error.value = (e as { reason?: string }).reason === 'INVALID_CANDY_GROUPS' ? 'invalidGroups' : 'requestError'
  } finally { busy.value = false }
}
function save() {
  if (form.value && valid.value) void load(form.value)
}
onMounted(() => load())
</script>
