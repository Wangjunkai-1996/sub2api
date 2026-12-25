<template>
  <section class="card" @keydown.enter.prevent>
    <div class="border-b border-gray-100 px-6 py-4 dark:border-dark-700">
      <h2 class="text-lg font-semibold">{{ t(k + 'settings') }}</h2>
      <p class="mt-1 text-sm text-gray-600 dark:text-dark-300">{{ t(k + 'scope') }}</p>
    </div>
    <div class="space-y-5 p-6">
      <p v-if="error" role="alert" class="text-sm text-red-600 dark:text-red-300">
        {{ t(k + 'requestError') }}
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

const { t } = useI18n()
const app = useAppStore()
const k = 'admin.accounts.candy.'
const form = ref<CandySettings>()
const error = ref(false)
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
const valid = computed(() => !fields.value.some(([key, min, max]) => invalid(key, min, max)))
async function load(value?: CandySettings) {
  busy.value = true
  error.value = false
  try {
    form.value = await candyAPI.settings(value)
    if (value) app.showSuccess(t(k + 'saved'))
  } catch { error.value = true }
  finally { busy.value = false }
}
function save() {
  if (form.value && valid.value) void load(form.value)
}
onMounted(() => load())
</script>
