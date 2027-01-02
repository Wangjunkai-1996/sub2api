import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import type { CandyCheck, CandyState } from '@/types'
import { candyAPI } from '@/api/admin/candy'
import AccountCandyHistory from '../AccountCandyHistory.vue'
import CandyDetailDialog from '../CandyDetailDialog.vue'
import CandyStatsDialog from '../CandyStatsDialog.vue'
import CandySettingsPanel from '../../settings/CandySettingsPanel.vue'
import { candyResult } from '../candyResult'

vi.mock('vue-chartjs', () => ({ Line: { template: '<div />' } }))
vi.mock('vue-i18n', () => ({ useI18n: () => ({ t: (key: string) => key }) }))
vi.mock('@/api/admin/candy', () => ({ candyAPI: { detail: vi.fn(), stats: vi.fn(), settings: vi.fn() } }))
vi.mock('@/stores/app', () => ({ useAppStore: () => ({ showSuccess: vi.fn() }) }))
enableAutoUnmount(afterEach)
afterEach(() => vi.restoreAllMocks())
const checks: CandyCheck[] = [
  { at: 1000, status: 'passed' },
  { at: 1180, status: 'calculation', answer: ' 29\n', model: 'gpt-test' },
  { at: 1360, status: 'failed' },
  { at: 1540, status: 'format', answer: '<b>?</b>', model: 'gpt-test' },
  { at: 1720, status: 'skipped', reason: 'busy' }
]
const state: CandyState = { status: 'degraded', last_at: 1540, valid_at: 1540, since: 1300, next_at: 1840,
  passed: 0, wrong: 3, failures: 0, protection: 'isolate', recovery_target: 3 }
const global = { stubs: {
  BaseDialog: { template: '<section><slot/><slot name="footer"/></section>' }, Line: true
} }

describe('AccountCandyHistory', () => {
  it('distinguishes Plus holds from rate-limit rechecks in the list and dialog', async () => {
    const held: CandyState = { ...state, protection: undefined, status: 'suspect', plus_held_at: 1300 }
    const list = mount(AccountCandyHistory, { props: { checks, state: held, name: 'A' } })
    expect(list.get('button').attributes('aria-label')).toContain('candy.plusHold')
    expect(list.text()).toContain('candy.suspect')
    vi.mocked(candyAPI.detail).mockResolvedValue({ state: held, valid: [], events: [], changes: [] })
    const dialog = mount(CandyDetailDialog, { props: { id: 1, name: 'A' }, global })
    await flushPromises()
    expect(dialog.get('[role="status"]').text()).toContain('candy.plusHold')
    expect(dialog.text()).toContain('candy.release')
    await list.setProps({ state: { ...held, review_pending: true } })
    expect(list.text()).toContain('candy.reviewPending')
    expect(list.text()).not.toContain('candy.plusHold')
  })

  it('shows a pending rate-limit recheck before normal scheduling resumes', async () => {
    const pending: CandyState = { ...state, status: 'recovering', passed: 1, review_pending: true }
    const list = mount(AccountCandyHistory, { props: { checks, state: pending, name: 'A' } })
    expect(list.get('button').attributes('aria-label')).toContain('candy.reviewPending')
    expect(list.text()).toContain('candy.progress')
    vi.mocked(candyAPI.detail).mockResolvedValue({ state: pending, valid: [], events: [], changes: [] })
    const dialog = mount(CandyDetailDialog, { props: { id: 1, name: 'A' }, global })
    await flushPromises()
    expect(dialog.get('[role="status"]').text()).toContain('candy.reviewPending')
  })

  it('keeps the list and details consistent without changing the account state or pass rate', async () => {
    const valid: CandyCheck[] = [
      { at: 1, status: 'passed', answer: '21' },
      { at: 2, status: 'calculation', answer: ' 29\n' },
      { at: 3, status: 'calculation', answer: '30' }
    ]
    const previews = valid.map(({ answer, ...c }) => ({ ...c, preview: answer?.trim() }))
    const list = mount(AccountCandyHistory, { props: { checks: previews, state, name: 'A' } })
    const bars = list.findAll('[role="img"]')
    expect(bars.map(b => b.classes())).toEqual([
      expect.arrayContaining(['bg-emerald-600', 'dark:bg-emerald-400']),
      expect.arrayContaining(['bg-red-600', 'dark:bg-red-400']),
      expect.arrayContaining(['bg-orange-600', 'dark:bg-orange-400'])
    ])
    expect(bars[2].attributes('title')).toContain('candy.resultSuspect · 30 · admin.accounts.candy.resultHint')
    expect(bars[2].attributes('aria-label')).toBe(bars[2].attributes('title'))
    expect(list.text()).toContain('candy.degraded')
    expect(list.text()).toContain('33.3% (3)')

    vi.mocked(candyAPI.detail).mockResolvedValue({ state, valid, events: valid, changes: valid })
    const dialog = mount(CandyDetailDialog, { props: { id: 9, name: 'A' }, global })
    await flushPromises()
    const answers = dialog.findAll('pre')
    expect(answers.map(a => a.text())).toEqual(['30', '29', '21'])
    expect(answers[0].classes()).toContain('text-orange-700')
    expect(answers[0].attributes('title')).toContain('candy.resultHint')
    expect(answers[1].classes()).toContain('text-red-700')
    expect(answers[2].classes()).toContain('text-emerald-700')
    expect(dialog.text()).toContain('candy.resultSuspect')
    expect(dialog.text()).toContain('candy.resultNormal')
  })

  it('respects accepted replies and only marks a standalone 29 as clearly degraded', () => {
    expect(candyResult({ at: 1, status: 'passed', preview: '答案是21个' }).label).toBe('resultNormal')
    for (const answer of ['129', '-29', '0', '290']) {
      expect(candyResult({ at: 1, status: 'calculation', answer }).label).toBe('resultSuspect')
    }
    expect(candyResult({ at: 1, status: 'format', answer: '29.5' }).label).toBe('resultSuspect')
    for (const answer of ['无法回答', '29 或 30', '先取 29 个…', '']) {
      expect(candyResult({ at: 1, status: 'format', answer }).label).toBe('format')
    }
    for (const status of ['failed', 'skipped', 'released'] as const) {
      expect(candyResult({ at: 1, status, answer: '29', http_status: 429 }).label).toBe(status)
    }
  })

  it('right-aligns 60 slots, excludes skipped and failed results, and opens details', async () => {
    const w = mount(AccountCandyHistory, { props: { checks, state, name: 'A', now: 1800000 } })
    const bars = w.get('[role="group"]')
    expect(bars.element.children).toHaveLength(60)
    expect(bars.findAll('[title]')).toHaveLength(3)
    expect(bars.element.lastElementChild?.getAttribute('title')).toContain('gpt-test')
    expect(w.text()).toContain('33.3% (3)')
    expect(w.text()).toContain('candy.isolate')
    expect(bars.findAll('[aria-label]').map(bar => bar.attributes('aria-label'))).toEqual(expect.arrayContaining([
      expect.stringContaining('candy.resultNormal'),
      expect.stringContaining('candy.resultDegraded')
    ]))
    await w.get('button').trigger('click')
    expect(w.emitted('open')).toHaveLength(1)
    await w.setProps({ state: { ...state, next_at: 3600 } })
    expect(w.text()).toContain('candy.retryMinutes')
    await w.setProps({ checks: [], state: { ...state, failures: 3 } })
    expect(w.text()).toContain('— (0)')
    expect(w.text()).toContain('candy.error')
    expect(w.text()).toContain('candy.isolate')
  })

  it('keeps protection visible and offers only a diagnostic after automatic checks stop', async () => {
    const stopped = { ...state, auto_stopped: true, next_at: 3600 }
    const list = mount(AccountCandyHistory, { props: { checks, state: stopped, name: 'A', now: 1800000 } })
    expect(list.text()).toContain('candy.stopped')
    expect(list.text()).not.toContain('candy.retryMinutes')
    expect(list.text()).toContain('candy.isolate')
    vi.mocked(candyAPI.detail).mockResolvedValue({ state: stopped, paused: false, valid: [], changes: [], events: [] })
    const w = mount(CandyDetailDialog, { props: { id: 9, name: 'A' }, global })
    await flushPromises()
    expect(w.text()).toContain('candy.stoppedHint')
    expect(w.text()).not.toContain('candy.retest')
    await w.findAll('button').find(b => b.text().endsWith('candy.diagnostic'))!.trigger('click')
    expect(candyAPI.detail).toHaveBeenLastCalledWith(9, 'diagnostic')
  })

  it('shows paused diagnostics in the event log without requesting a regular retest', async () => {
    const detail = { state, paused: true, valid: [], changes: [], events: [] }
    vi.mocked(candyAPI.detail).mockResolvedValueOnce(detail).mockResolvedValueOnce({
      ...detail, events: [{ ...checks[1], manual: true, diagnostic: true }]
    })
    const w = mount(CandyDetailDialog, { props: { id: 9, name: 'A' }, global })
    await flushPromises()
    expect(w.text()).toContain('candy.diagnosticHint')
    expect(w.text()).not.toContain('candy.retest')
    await w.findAll('button').find(b => b.text().endsWith('candy.diagnostic'))!.trigger('click')
    await flushPromises()
    expect(candyAPI.detail).toHaveBeenLastCalledWith(9, 'diagnostic')
    expect(w.text()).toContain('candy.resultDegraded')
    expect(w.get('pre').text()).toBe('29')
    expect(w.text()).toContain('candy.valid (0)')
    expect(w.emitted('changed')).toBeUndefined()
  })

  it('escapes wrong answers, keeps skip reasons and requires confirmation for release', async () => {
    const detail = { state, valid: [checks[1], checks[3]], events: checks, changes: [checks[3]] }
    vi.mocked(candyAPI.detail).mockResolvedValue(detail)
    const w = mount(CandyDetailDialog, { props: { id: 9, name: 'A' }, global })
    await flushPromises()
    expect(w.get('pre').element.textContent).toBe('<b>?</b>')
    expect(w.find('pre b').exists()).toBe(false)
    expect(w.text()).toContain('gpt-test')
    expect(w.text()).toContain('candy.resultDegraded')
    const click = async (key: string) => {
      await w.findAll('button').find(b => b.text().includes('candy.' + key))!.trigger('click')
      await flushPromises()
    }
    await click('events')
    expect(w.text()).toContain('candy.reasons.busy')
    await click('changes')
    expect(w.text()).toContain('candy.format')
    await click('retest')
    expect(candyAPI.detail).toHaveBeenLastCalledWith(9, 'manual')
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(false)
    await click('release')
    expect(w.emitted('changed')).toHaveLength(1)
    confirm.mockReturnValue(true)
    await click('release')
    expect(candyAPI.detail).toHaveBeenLastCalledWith(9, 'release')
    expect(w.emitted('changed')).toHaveLength(2)
    vi.mocked(candyAPI.detail).mockRejectedValueOnce({ status: 409 })
    await click('retest')
    expect(w.get('[role="alert"]').text()).toContain('cooldown')
    vi.mocked(candyAPI.detail).mockRejectedValueOnce({ status: 503, reason: 'CANDY_GROUP_ASSIGNMENT_FAILED' })
    await click('retest')
    expect(w.get('[role="alert"]').text()).toContain('groupAssignmentFailed')
    expect(candyAPI.detail).toHaveBeenLastCalledWith(9)
    expect(w.emitted('changed')).toHaveLength(3)
  })

  it('reports burst groups, sorts exits and drills down with the historical window and model', async () => {
    const counts = { total: 8, degraded: 3, normal: 5, suspect: 0, recovering: 0, unknown: 0, error: 0 }
    vi.mocked(candyAPI.stats).mockResolvedValue({ counts, models: ['gpt-test'], hours: [], alerts: [1],
      exits: [{ ...counts, exit: 'proxy:2', name: 'B' }, { ...counts, total: 2, degraded: 1, exit: 'direct', name: '' }] })
    const w = mount(CandyStatsDialog, { global })
    await flushPromises()
    expect(w.get('[role="alert"]').text()).toContain('candy.alert')
    expect(w.get('tbody tr').text()).toContain('candy.few')
    await w.findAll('select')[0].setValue(6)
    await w.findAll('select')[1].setValue('gpt-test')
    await flushPromises()
    expect(candyAPI.stats).toHaveBeenLastCalledWith(6, 'gpt-test')
    await w.get('thead button').trigger('click')
    await w.get('tbody button').trigger('click')
    expect(w.emitted('filter')).toEqual([['proxy:2', 6, 'gpt-test']])
  })

  it('assigns multiple active OpenAI groups per result, and keeps rules while disabled', async () => {
    vi.mocked(candyAPI.settings).mockResolvedValue({ enabled: false, mode: 'monitor', wrong: 3, recovery: 3,
      normal_minutes: 3, max_minutes: 18, retry_seconds: 30, degraded_minutes: 5, idle_minutes: 60,
      max_percent: 30, min_available: 1, burst_guard: true,
      group_routing: { enabled: true, normal: [], suspect: [], degraded: [13] } })
    const w = mount(CandySettingsPanel, { props: { groups: [
      { id: 12, name: 'Pro', platform: 'openai', status: 'active' },
      { id: 13, name: 'Plus', platform: 'openai', status: 'active' },
      { id: 14, name: 'Hidden', platform: 'openai', status: 'inactive' },
      { id: 15, name: 'Other', platform: 'gemini', status: 'active' }
    ] } })
    await flushPromises()
    expect(w.findAll('tbody tr')).toHaveLength(2)
    const cells = w.findAll('tbody input')
    expect(cells[5].attributes('aria-label')).toContain('Plus · admin.accounts.candy.resultDegraded')
    expect((cells[5].element as HTMLInputElement).checked).toBe(true)
    await cells[5].setValue(false)
    expect(w.get('button').attributes('disabled')).toBeDefined()
    expect(w.get('[role="alert"]').text()).toContain('selectGroups')
    for (const i of [0, 3, 4, 5]) await cells[i].setValue(true)
    await w.get('button').trigger('click')
    await flushPromises()
    const targets = { normal: [12, 13], suspect: [13], degraded: [13] }
    expect(candyAPI.settings).toHaveBeenLastCalledWith(expect.objectContaining({ group_routing: { enabled: true, ...targets } }))
    await w.setProps({ groups: [{ id: 12, name: 'Pro', platform: 'openai', status: 'active' }] })
    expect(w.get('[role="alert"]').text()).toContain('invalidGroups')
    expect(w.get('button').attributes('disabled')).toBeDefined()
    await w.get('input[name="candy-group-routing"]').setValue(false)
    expect(w.find('table').exists()).toBe(false)
    await w.get('button').trigger('click')
    expect(candyAPI.settings).toHaveBeenLastCalledWith(expect.objectContaining({ group_routing: { enabled: false, ...targets } }))
  })

  it('validates settings before saving and never activates protection by default', async () => {
    vi.mocked(candyAPI.settings).mockResolvedValue({ enabled: true, mode: 'monitor', wrong: 3, recovery: 3,
      normal_minutes: 3, max_minutes: 18, retry_seconds: 30, degraded_minutes: 5, idle_minutes: 60,
      max_percent: 30, min_available: 1, burst_guard: true })
    const w = mount(CandySettingsPanel)
    await flushPromises()
    expect(w.get('input:checked[type="radio"]').attributes('value')).toBe('monitor')
    await w.get('input[type="number"]').setValue(0)
    expect(w.get('button').attributes('disabled')).toBeDefined()
    await w.get('input[type="number"]').setValue(4)
    await w.get('button').trigger('click')
    expect(candyAPI.settings).toHaveBeenLastCalledWith(expect.objectContaining({ wrong: 4, mode: 'monitor' }))
  })
})
