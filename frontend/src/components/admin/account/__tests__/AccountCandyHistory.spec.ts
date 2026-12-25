import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import type { CandyCheck, CandyState } from '@/types'
import { candyAPI } from '@/api/admin/candy'
import AccountCandyHistory from '../AccountCandyHistory.vue'
import CandyDetailDialog from '../CandyDetailDialog.vue'
import CandyStatsDialog from '../CandyStatsDialog.vue'
import CandySettingsPanel from '../../settings/CandySettingsPanel.vue'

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
  it('right-aligns 60 slots, excludes skipped and failed results, and opens details', async () => {
    const w = mount(AccountCandyHistory, { props: { checks, state, name: 'A', now: 1800000 } })
    const bars = w.get('[role="group"]')
    expect(bars.element.children).toHaveLength(60)
    expect(bars.findAll('[title]')).toHaveLength(3)
    expect(bars.element.lastElementChild?.getAttribute('title')).toContain('gpt-test')
    expect(w.text()).toContain('33.3% (3)')
    expect(w.text()).toContain('candy.isolate')
    await w.get('button').trigger('click')
    expect(w.emitted('open')).toHaveLength(1)
    await w.setProps({ checks: [], state: { ...state, failures: 3 } })
    expect(w.text()).toContain('— (0)')
    expect(w.text()).toContain('candy.error')
    expect(w.text()).toContain('candy.isolate')
  })

  it('escapes wrong answers, keeps skip reasons and requires confirmation for release', async () => {
    const detail = { state, valid: [checks[1], checks[3]], events: checks, changes: [checks[3]] }
    vi.mocked(candyAPI.detail).mockResolvedValue(detail)
    const w = mount(CandyDetailDialog, { props: { id: 9, name: 'A' }, global })
    await flushPromises()
    expect(w.get('pre').element.textContent).toBe('<b>?</b>')
    expect(w.find('pre b').exists()).toBe(false)
    expect(w.text()).toContain('gpt-test')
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
