import { apiClient } from '../client'
import type { CandyCheck, CandyState, CandyStatus } from '@/types'

export interface CandyDetail {
  paused?: boolean
  state: CandyState
  valid: CandyCheck[]
  events: CandyCheck[]
  changes: CandyCheck[]
}

export interface CandyGroupRouting {
  enabled: boolean
  normal: number[]
  suspect: number[]
  degraded: number[]
}

export interface CandySettings {
  group_routing?: CandyGroupRouting
  enabled: boolean
  mode: 'monitor' | 'demote' | 'isolate'
  wrong: number
  recovery: number
  normal_minutes: number
  max_minutes: number
  retry_seconds: number
  degraded_minutes: number
  idle_minutes: number
  max_percent: number
  min_available: number
  burst_guard: boolean
}

type Counts = Record<CandyStatus | 'total' | 'error', number>
export interface CandyStats {
  counts: Counts
  alerts: number[] | null
  models: string[]
  exits: (Counts & { exit: string; name: string })[]
  hours: (Counts & { at: number })[]
}

export interface CandyAutoResult {
  updated_ids: number[]
  busy_ids: number[]
  skipped_ids: number[]
}

export const candyAPI = {
  async setAuto(accountIds: number[], enabled: boolean) {
    return (await apiClient.put<CandyAutoResult>('/admin/accounts/candy/auto', {
      account_ids: accountIds, enabled
    })).data
  },
  async detail(id: number, operation?: 'manual' | 'diagnostic' | 'release') {
    const url = `/admin/accounts/${id}/candy`
    return (operation
      ? await apiClient.post<CandyDetail>(`${url}/${operation}`, undefined, { timeout: 70000 })
      : await apiClient.get<CandyDetail>(url)).data
  },
  async stats(hours: number, model: string) {
    return (await apiClient.get<CandyStats>('/admin/accounts/candy/stats', {
      params: { candy_hours: hours, candy_model: model }
    })).data
  },
  async settings(value?: CandySettings) {
    const url = '/admin/accounts/candy/settings'
    return (value ? await apiClient.put<CandySettings>(url, value) : await apiClient.get<CandySettings>(url)).data
  }
}
