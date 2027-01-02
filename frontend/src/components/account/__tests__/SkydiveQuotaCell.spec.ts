import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import { createI18n } from 'vue-i18n'
import { refreshSkydiveQuota } from '@/api/admin/accounts'
import zh from '@/i18n/locales/zh/admin/accounts'
import type { SkydiveQuota } from '@/types'
import SkydiveQuotaCell from '../SkydiveQuotaCell.vue'

vi.mock('@/api/admin/accounts', () => ({ refreshSkydiveQuota: vi.fn() }))
const refresh = vi.mocked(refreshSkydiveQuota)
const now = Date.parse('2026-12-28T17:42:00Z') / 1000
const trial: SkydiveQuota = {
  status: 'ok', checked_at: now, expires_at: now + 300, remaining_percent: 75, is_trial: true,
  reset_at: now + 62, will_reset: true, trial_minutes: 45, trial_ends_at: now + 86400
}
const cell = (snapshot: SkydiveQuota = trial) => mount(SkydiveQuotaCell, {
  props: { accountId: 1, snapshot: { binding: 'a', ...snapshot } },
  global: { plugins: [createI18n({ legacy: false, locale: 'zh', messages: { zh: { admin: zh } } })] }
})

enableAutoUnmount(afterEach)
beforeEach(() => {
  vi.useFakeTimers()
  vi.setSystemTime(now * 1000)
  refresh.mockReset()
})
afterEach(() => { vi.useRealTimers() })

describe('SkydiveQuotaCell', () => {
  it('renders a local trial timestamp and expires without resetting to full or auto-querying', async () => {
    const wrapper = cell()
    expect(wrapper.text()).toContain('试用')
    expect(wrapper.text()).toContain('剩余 75%')
    expect(wrapper.text()).toContain('约 45 分钟')
    expect(wrapper.get('[role=progressbar]').attributes('aria-valuenow')).toBe('75')
    const reset = new Date((now + 62) * 1000)
    expect(wrapper.get('time').attributes('datetime')).toBe(reset.toISOString())
    expect(wrapper.get('time').text()).toContain(reset.toTimeString().slice(0, 5))
    expect(wrapper.text()).toContain('2分')
    await vi.advanceTimersByTimeAsync(3000)
    expect(wrapper.text()).toContain('59秒')
    await vi.advanceTimersByTimeAsync(59000)
    expect(wrapper.text()).toContain('已过期')
    expect(wrapper.text()).not.toMatch(/%|分钟/)
    expect(refresh).not.toHaveBeenCalled()
  })

  it('never estimates shared or unknown windows and handles explicit no-reset', () => {
    const shared = cell({ ...trial, is_trial: false, remaining_percent: 20, will_reset: false })
    expect(shared.text()).toContain('共享')
    expect(shared.text()).toContain('剩余 20%')
    expect(shared.text()).toContain('不再重置')
    expect(shared.text()).not.toContain('分钟')
    const other = cell({ ...trial, is_trial: undefined })
    expect(other.text()).toContain('类型未知')
    expect(other.text()).not.toContain('分钟')
    const zero = cell({ ...trial, status: 'exhausted', remaining_percent: 0 })
    expect(zero.text()).toContain('已耗尽')
    expect(zero.text()).toContain('剩余 0%')
  })

  it.each([undefined, NaN, -1, 101, Infinity])('displays invalid %s as unknown', remaining_percent => {
    expect(cell({ ...trial, remaining_percent }).text()).toContain('额度未知')
  })

  it('ends the estimate at the promotional boundary even before a later reset', async () => {
    const wrapper = cell({ ...trial, trial_ends_at: now + 1 })
    expect(wrapper.text()).not.toContain('重置')
    await vi.advanceTimersByTimeAsync(1000)
    expect(wrapper.text()).not.toMatch(/%|分钟/)
  })

  it('isolates a manual refresh, discards stale rows and clears values after failure', async () => {
    const wrapper = cell({})
    expect(wrapper.text()).toContain('未查询')
    expect(refresh).not.toHaveBeenCalled()
    refresh.mockResolvedValueOnce(trial)
    await wrapper.get('button').trigger('click')
    await flushPromises()
    expect(refresh).toHaveBeenCalledWith(1, 'a')
    expect(wrapper.text()).toContain('75%')
    await wrapper.setProps({ snapshot: { ...trial, binding: 'a', checked_at: now - 20, remaining_percent: 33 } })
    expect(wrapper.text()).toContain('75%')
    refresh.mockRejectedValueOnce(new Error('private'))
    await wrapper.get('button').trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('查询失败')
    expect(wrapper.text()).not.toMatch(/%|private/)
  })

  it.each([[2, 'b'], [1, 'b']] as const)('discards late responses after switching account or workspace %s', async (id, binding) => {
    const wrapper = cell()
    let resolve!: (value: SkydiveQuota) => void
    refresh.mockReturnValueOnce(new Promise(done => { resolve = done }))
    await wrapper.get('button').trigger('click')
    expect(wrapper.text()).toContain('查询中')
    await wrapper.setProps({ accountId: id, snapshot: { binding } })
    resolve({ ...trial, checked_at: now + 1 })
    await flushPromises()
    expect(wrapper.text()).toContain('未查询')
    expect(wrapper.text()).not.toContain('75%')
  })

  it('keeps missing identity unavailable and refuses invalid timestamps', async () => {
    const wrapper = cell()
    await wrapper.setProps({ snapshot: { binding: '', status: 'unavailable' } })
    expect(wrapper.text()).toContain('查询不可用')
    expect(wrapper.find('button').exists()).toBe(false)
    expect(cell({ ...trial, reset_at: 1e15 }).text()).toContain('额度未知')
  })

  it('does not keep a balance after a malformed response or a denied query', async () => {
    const wrapper = cell()
    refresh.mockResolvedValueOnce({})
    await wrapper.get('button').trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('额度未知')
    expect(wrapper.find('[role=progressbar]').exists()).toBe(false)
    refresh.mockRejectedValueOnce({ status: 403 })
    await wrapper.get('button').trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('查询被拒')
    expect(wrapper.text()).not.toContain('已耗尽')
  })

  it('disables retries during backoff without implying exhaustion', async () => {
    const wrapper = cell({ status: 'rate_limited', checked_at: now, retry_at: now + 3 })
    expect(wrapper.text()).toContain('查询限频')
    expect(wrapper.text()).not.toContain('耗尽')
    expect(wrapper.get('button').attributes('disabled')).toBeDefined()
    await vi.advanceTimersByTimeAsync(3000)
    expect(wrapper.get('button').attributes('disabled')).toBeUndefined()
  })
})
