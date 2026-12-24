import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, mount } from '@vue/test-utils'
import type { CandyCheck } from '@/types'
import AccountCandyHistory from '../AccountCandyHistory.vue'

vi.mock('vue-i18n', () => ({ useI18n: () => ({ t: (key: string) => key }) }))
enableAutoUnmount(afterEach)

const checks: CandyCheck[] = [
  { at: 1000, status: 'passed' },
  { at: 1180, status: 'calculation', answer: ' 29\n', model: 'gpt-test' },
  { at: 1360, status: 'failed' },
  { at: 1540, status: 'format', answer: '<b>?</b>', model: 'gpt-test' },
]

function render(history = checks) {
  return mount(AccountCandyHistory, {
    props: { checks: history, name: 'Account A' },
    global: {
      stubs: {
        BaseDialog: { template: '<section><slot/><button @click="$emit(\'close\')">Close</button></section>' },
      },
    },
  })
}

describe('AccountCandyHistory', () => {
  it('right-aligns 60 slots and makes wrong answers and gray bars clickable', async () => {
    const wrapper = render()
    const bars = wrapper.get('[role="group"]')
    expect(bars.element.children).toHaveLength(60)
    expect(bars.element.lastElementChild?.tagName).toBe('BUTTON')
    const buttons = bars.findAll('button')
    expect(buttons).toHaveLength(3)
    await buttons[0].trigger('click')
    expect(wrapper.get('pre').element.textContent).toBe(' 29\n')
    expect(wrapper.get('section').text()).toContain('gpt-test')
    expect(wrapper.get('section').text()).toContain('candy.calculation')
    await wrapper.setProps({ checks: checks.slice(2) })
    expect(wrapper.get('pre').element.textContent).toBe(' 29\n')
    await wrapper.get('section').findAll('button')[1].trigger('click')
    expect(wrapper.get('pre').text()).toBe('<b>?</b>')
    expect(wrapper.find('pre b').exists()).toBe(false)
    expect(wrapper.get('section').text()).toContain('candy.format')
  })

  it('shows skip reasons and navigates gray records separately from answers', async () => {
    const wrapper = render([...checks, { at: 1720, status: 'skipped', reason: 'busy' }])
    await wrapper.get('[role="group"]').findAll('button')[3].trigger('click')
    expect(wrapper.get('section').text()).toContain('candy.reasons.busy')
    expect(wrapper.find('pre').exists()).toBe(false)
    await wrapper.get('section').findAll('button')[0].trigger('click')
    expect(wrapper.get('section').text()).toContain('candy.reasons.legacy')
  })

  it('opens the latest wrong answer from the shortcut and closes it', async () => {
    const wrapper = render()
    await wrapper.get('button').trigger('click')
    expect(wrapper.get('pre').text()).toBe('<b>?</b>')
    await wrapper.get('section').findAll('button')[2].trigger('click')
    expect(wrapper.find('section').exists()).toBe(false)
  })

  it('has no error action when no answers have been recorded', () => {
    const wrapper = render([])
    expect(wrapper.find('button').exists()).toBe(false)
    expect(wrapper.get('[role="group"]').element.children).toHaveLength(60)
  })
})
