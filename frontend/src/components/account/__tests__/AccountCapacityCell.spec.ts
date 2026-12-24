import { mount } from '@vue/test-utils'
import { describe, expect, it, vi } from 'vitest'

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({
      t: (key: string, params?: Record<string, number>) => {
        if (key.endsWith('capacityFormula')) {
          return `${params?.eligible} IP x ${params?.perEgress} = ${params?.capacity}`
        }
        if (key.endsWith('capacityDetail')) {
          return `${params?.configured}/${params?.eligible}/${params?.degraded}`
        }
        return key
      }
    })
  }
})

import AccountCapacityCell from '../AccountCapacityCell.vue'

describe('AccountCapacityCell egress capacity', () => {
  it('uses server-computed effective capacity and shows the shared per-egress formula', () => {
    const wrapper = mount(AccountCapacityCell, {
      props: {
        account: {
          id: 1,
          platform: 'openai',
          type: 'oauth',
          concurrency: 4,
          current_concurrency: 2,
          egress_summary: {
            configured_route_count: 3,
            eligible_route_count: 3,
            degraded_route_count: 0,
            concurrency_per_egress: 4,
            effective_capacity: 12,
            current_concurrency: 5,
            bindings: [
              { route_id: 1, name: 'Local', observed_ip: '51.81.109.154', current_concurrency: 1 },
              { route_id: 2, name: 'RN-104', observed_ip: '104.223.77.152', current_concurrency: 2 },
              { route_id: 3, name: 'RN-67', observed_ip: '67.215.237.47', current_concurrency: 2 }
            ]
          }
        } as any
      }
    })

    expect(wrapper.text()).toContain('5/12')
    expect(wrapper.get('[data-testid="egress-capacity-formula"]').text()).toBe('3 IP x 4 = 12')
    const breakdown = wrapper.get('[data-testid="egress-capacity-breakdown"]').text()
    expect(breakdown).toContain('51.***.***.1541/4')
    expect(breakdown).toContain('104.***.***.1522/4')
    expect(breakdown).toContain('67.***.***.472/4')
    expect(breakdown).not.toContain('51.81.109.154')
    expect(breakdown).not.toContain('104.223.77.152')
    expect(breakdown).not.toContain('67.215.237.47')
  })

  it('falls back to legacy account concurrency when no egress summary is present', () => {
    const wrapper = mount(AccountCapacityCell, {
      props: {
        account: {
          id: 2,
          platform: 'openai',
          type: 'apikey',
          concurrency: 7,
          current_concurrency: 3
        } as any
      }
    })

    expect(wrapper.text()).toContain('3/7')
    expect(wrapper.find('[data-testid=concurrency-observation]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="egress-capacity-formula"]').exists()).toBe(false)
  })

  it('shows the observed limit and recommendation separately from the configured capacity', async () => {
    const stats = {
      peak: 45, samples: 234, limits: 4, average: 41.5, recommended: 39, recommended_samples: 110, recommended_limits: 1,
      last: { at_ms: 1700000000000, current: 42, start: 43, peak_10s: 45, starts_60s: 117, reason: 'transient', probe: true, model: 'model-a' }
    }
    const account = { platform: 'openai', type: 'oauth', concurrency: 50, current_concurrency: 10, openai_concurrency: stats }
    const wrapper = mount(AccountCapacityCell, {
      props: { account: account as any }, global: { stubs: { teleport: true } }
    })
    const trigger = wrapper.get('[data-testid=concurrency-observation]')
    expect(trigger.text()).toContain('42')
    expect(trigger.text()).toContain('39')
    expect(wrapper.text()).toContain('10/50')
    await trigger.trigger('click')
    expect(wrapper.get('[role=tooltip]').text()).toContain('model-a')
    expect(wrapper.text()).toContain('concurrencyStats.probe')
    expect(wrapper.text()).toContain('concurrencyStats.evidence')
    await wrapper.setProps({ account: { ...account, openai_concurrency: { ...stats, last: undefined, recommended: undefined } } as any })
    expect(trigger.text()).not.toContain('39')
    expect(wrapper.text()).toContain('concurrencyStats.pending')
    expect(wrapper.text()).toContain('concurrencyStats.noLimit')
    expect(wrapper.text()).toContain('10/50')
    wrapper.unmount()
  })
})
