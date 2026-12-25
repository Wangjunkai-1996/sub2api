import { expect, it, vi } from 'vitest'
import { list, listWithEtag } from '@/api/admin/accounts'

const get = vi.hoisted(() => vi.fn())
vi.mock('@/api/client', () => ({ apiClient: { get } }))

for (const fetchPage of [list, listWithEtag]) {
  it(`${fetchPage.name} rejects legacy pages only for active candy filters`, async () => {
    const page = { items: [{ id: 1 }] }
    get.mockResolvedValue({ status: 200, data: page })
    await expect(fetchPage(1, 20, { candy_status: 'error' })).rejects.toThrow('Candy filter')
    await expect(fetchPage(1, 20, { candy_exit: 'direct' })).rejects.toThrow('Candy filter')
    await expect(fetchPage(1, 20, { candy_status: '' })).resolves.toBeDefined()
    get.mockResolvedValue({ status: 200, data: { items: [{ id: 1, candy_state: { status: 'normal' } }] } })
    await expect(fetchPage(1, 20, { candy_status: 'normal' })).resolves.toBeDefined()
  })
}
