import { expect, it } from 'bun:test'

import { app } from './app'

type Responder = (query: string) => unknown
const chTest = (globalThis as unknown as { chTest: { respond: Responder } }).chTest

const request = (path: string) =>
  app.handle(new Request(`http://localhost${path}`))

it('exposes request counters and data freshness', async () => {
  chTest.respond = (query) =>
    query.includes("dateDiff('second', max(ts)") ? [{ table: 'equities_prices', seconds: 12 }] : []

  await request('/health')
  await new Promise((resolve) => setTimeout(resolve, 10))
  const res = await request('/metrics')

  expect(res.status).toBe(200)
  expect(res.headers.get('content-type')).toContain('text/plain')
  const body = await res.text()
  expect(body).toContain('api_requests_total{route="/health",status="200"}')
  expect(body).toContain('api_request_duration_seconds_bucket{route="/health"')
  expect(body).toContain('pipeline_freshness_seconds{table="equities_prices"} 12')
})
