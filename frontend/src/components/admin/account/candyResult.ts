import type { CandyCheck } from '@/types'

const normal = {
  label: 'resultNormal',
  text: 'text-emerald-700 dark:text-emerald-300',
  bar: 'h-3 bg-emerald-600 dark:bg-emerald-400'
}
const degraded = {
  label: 'resultDegraded',
  text: 'text-red-700 dark:text-red-300',
  bar: 'h-2 bg-red-600 dark:bg-red-400'
}
const suspect = {
  label: 'resultSuspect',
  text: 'text-orange-700 dark:text-orange-300',
  bar: 'h-2.5 bg-orange-600 dark:bg-orange-400',
  hint: 'resultHint'
}

interface CandyResult {
  label: string
  text: string
  bar: string
  hint?: string
}

// Keep server grading for 21, including accepted replies with units or truncated previews.
export function candyResult(check: CandyCheck): CandyResult {
  if (check.status === 'passed') return normal
  if (check.status === 'calculation' || check.status === 'format') {
    const answer = (check.answer || check.preview || '').trim()
    if (answer === '29') return degraded
    if (answer && (check.status === 'calculation' || /^[+−-]?\d+(?:\.\d+)?$/.test(answer))) return suspect
  }
  return { label: check.status, text: '', bar: 'h-1.5 bg-gray-500 dark:bg-dark-400' }
}
