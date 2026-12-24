<template>
  <div class="mt-1 w-[210px] text-xs text-gray-500 dark:text-gray-400" @click.stop>
    <div class="flex items-center justify-between">
      <span :title="t('admin.accounts.candy.hint')">{{ t('admin.accounts.candy.label') }}</span>
      <button
        v-if="wrong.length"
        type="button"
        class="font-medium text-red-600 hover:underline dark:text-red-400"
        @click="open(wrong[wrong.length - 1])"
      >
        {{ t('admin.accounts.candy.view') }}
      </button>
    </div>
    <div class="grid h-5 grid-cols-[repeat(60,1fr)] items-end" :aria-label="t('admin.accounts.candy.hint')" role="group">
      <span
        v-for="n in Math.max(0, 60 - checks.length)"
        :key="-n"
        class="mr-px h-1 rounded-sm bg-gray-200 dark:bg-dark-600"
      />
      <template v-for="check in checks" :key="check.at">
        <button
          v-if="check.status !== 'passed'"
          type="button"
          class="group flex h-full items-end pr-px focus-visible:outline focus-visible:outline-2 focus-visible:outline-current"
          :aria-label="describe(check)"
          :title="describe(check)"
          @click="open(check)"
        >
          <span class="w-full rounded-sm group-hover:h-full" :class="isWrong(check) ? 'h-3 bg-red-500 dark:bg-red-400' : 'h-2 bg-gray-400 dark:bg-gray-500'" />
        </button>
        <span
          v-else
          class="mr-px h-4 rounded-sm bg-emerald-500 dark:bg-emerald-400"
          :title="describe(check)"
        />
      </template>
    </div>
  </div>
  <BaseDialog
    v-if="selected"
    :show="true"
    :title="t('admin.accounts.candy.title')"
    width="narrow"
    @close="snapshot = []"
  >
    <div class="space-y-3 whitespace-normal break-words text-sm text-gray-700 dark:text-gray-200">
      <div>
        <p class="font-semibold">{{ name }}</p>
        <p class="text-xs text-gray-500 dark:text-gray-400">{{ timestamp(selected) }}<span v-if="selected.model"> · {{ selected.model }}</span></p>
      </div>
      <p v-if="!isWrong(selected)">
        {{ t('admin.accounts.candy.' + selected.status) }} ·
        {{ t('admin.accounts.candy.reasons.' + (selected.reason || 'legacy'), { code: selected.http_status }) }}
      </p>
      <p v-else>
        <span class="font-medium text-red-600 dark:text-red-400">{{ t('admin.accounts.candy.' + selected.status) }}</span>
        · {{ t('admin.accounts.candy.expected') }}
      </p>
      <div v-if="isWrong(selected)">
        <p class="mb-1 text-xs text-gray-500 dark:text-gray-400">{{ t('admin.accounts.candy.answer') }}</p>
        <pre class="max-h-64 overflow-auto whitespace-pre-wrap break-words rounded-lg bg-gray-100 p-3 dark:bg-dark-900">{{ selected.answer }}</pre>
      </div>
      <div v-if="snapshot.length > 1" class="flex items-center justify-between">
        <button type="button" class="btn btn-secondary btn-sm" :disabled="index === 0" @click="index--">
          {{ t('admin.accounts.candy.previous') }}
        </button>
        <span>{{ index + 1 }} / {{ snapshot.length }}</span>
        <button type="button" class="btn btn-secondary btn-sm" :disabled="index === snapshot.length - 1" @click="index++">
          {{ t('admin.accounts.candy.next') }}
        </button>
      </div>
    </div>
  </BaseDialog>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import BaseDialog from '@/components/common/BaseDialog.vue'
import type { CandyCheck } from '@/types'

const props = defineProps<{ checks: CandyCheck[]; name: string }>()
const { t } = useI18n()
const isWrong = (check: CandyCheck) => check.status === 'calculation' || check.status === 'format'
const wrong = computed(() => props.checks.filter(isWrong))
const snapshot = ref<CandyCheck[]>([])
const index = ref(0)
const selected = computed(() => snapshot.value[index.value])
const timestamp = (check: CandyCheck) => new Date(check.at * 1000).toLocaleString()
const describe = (check: CandyCheck) => timestamp(check) + ' · ' + t('admin.accounts.candy.' + check.status)

function open(check: CandyCheck) {
  // Keep the selected answer stable while the account list refreshes.
  snapshot.value = isWrong(check) ? wrong.value : props.checks.filter(c => c.status === 'skipped' || c.status === 'failed')
  index.value = snapshot.value.indexOf(check)
}
</script>
