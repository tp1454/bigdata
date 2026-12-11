import { Elysia } from 'elysia'

import { ch } from '../clickhouse'

const BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]
const starts = new WeakMap<Request, number>()

type RouteStats = { buckets: number[]; sum: number; count: number }

const requests = new Map<string, number>()
const durations = new Map<string, RouteStats>()

const escape = (value: string): string =>
  value.replace(/\\/g, '\\\\').replace(/"/g, '\\"')

const routeOf = (request: Request): string => {
  const path = new URL(request.url).pathname
  if (path.startsWith('/alphavantage/')) return path
  if (path === '/health' || path === '/metrics' || path === '/query') return path
  if (path.startsWith('/api/')) return path
  return 'other'
}

const record = (route: string, status: number, seconds?: number): void => {
  const key = `${route}|${status}`
  requests.set(key, (requests.get(key) ?? 0) + 1)
  if (seconds === undefined) return
  const stats =
    durations.get(route) ??
    ({
      buckets: BUCKETS.map(() => 0),
      sum: 0,
      count: 0,
    } satisfies RouteStats)
  stats.count += 1
  stats.sum += seconds
  BUCKETS.forEach((bound, index) => {
    if (seconds <= bound) stats.buckets[index] += 1
  })
  durations.set(route, stats)
}

type Freshness = { table: string; seconds: number }

const FRESHNESS_SQL = `SELECT 'equities_prices' AS table, dateDiff('second', max(ts), now()) AS seconds FROM analytics.equities_prices
UNION ALL SELECT 'crypto_trades', dateDiff('second', max(timestamp), now()) FROM analytics.crypto_trades
UNION ALL SELECT 'crypto_market_data', dateDiff('second', max(timestamp), now()) FROM analytics.crypto_market_data
UNION ALL SELECT 'forex_rates', dateDiff('second', max(timestamp), now()) FROM analytics.forex_rates
UNION ALL SELECT 'crypto_ohlcv', dateDiff('second', max(timestamp), now()) FROM analytics.crypto_ohlcv
UNION ALL SELECT 'options_metrics', dateDiff('second', max(timestamp), now()) FROM analytics.options_metrics
UNION ALL SELECT 'macro_indicators', dateDiff('second', max(timestamp), now()) FROM analytics.macro_indicators
UNION ALL SELECT 'company_filings', dateDiff('second', max(filing_date), now()) FROM analytics.company_filings
UNION ALL SELECT 'corporate_actions', dateDiff('second', max(action_date), now()) FROM analytics.corporate_actions
UNION ALL SELECT 'fundamentals', dateDiff('second', max(end_date), now()) FROM analytics.fundamentals
UNION ALL SELECT 'insider_transactions', dateDiff('second', max(transaction_date), now()) FROM analytics.insider_transactions
UNION ALL SELECT 'institutional_holdings', dateDiff('second', max(filing_date), now()) FROM analytics.institutional_holdings
UNION ALL SELECT 'symbol_catalog', dateDiff('second', max(ingested_at), now()) FROM analytics.symbol_catalog
UNION ALL SELECT 'pipeline_errors', dateDiff('second', max(ts), now()) FROM analytics.pipeline_errors`

let freshness: { at: number; rows: Freshness[] } = { at: 0, rows: [] }

async function freshnessRows(): Promise<Freshness[]> {
  if (Date.now() - freshness.at < 10_000) return freshness.rows
  try {
    const rs = await ch.query({ query: FRESHNESS_SQL, format: 'JSONEachRow' })
    const data = await rs.json<{ table: string; seconds: number }>()
    freshness = {
      at: Date.now(),
      rows: data.map((row) => ({
        table: String(row.table),
        seconds: Number(row.seconds),
      })),
    }
  } catch {
    // A scrape must not fail because ClickHouse is briefly unavailable.
  }
  return freshness.rows
}

function render(gaps: Freshness[]): string {
  const lines = [
    '# HELP api_requests_total HTTP requests handled by the API.',
    '# TYPE api_requests_total counter',
  ]
  for (const [key, value] of [...requests.entries()].sort()) {
    const [route, status] = key.split('|')
    lines.push(
      `api_requests_total{route="${escape(route)}",status="${escape(status)}"} ${value}`,
    )
  }

  lines.push(
    '# HELP api_request_duration_seconds Request latency by route.',
    '# TYPE api_request_duration_seconds histogram',
  )
  for (const [route, stats] of [...durations.entries()].sort()) {
    let cumulative = 0
    BUCKETS.forEach((bound, index) => {
      cumulative += stats.buckets[index]
      lines.push(
        `api_request_duration_seconds_bucket{route="${escape(route)}",le="${bound}"} ${cumulative}`,
      )
    })
    lines.push(
      `api_request_duration_seconds_bucket{route="${escape(route)}",le="+Inf"} ${stats.count}`,
    )
    lines.push(
      `api_request_duration_seconds_sum{route="${escape(route)}"} ${stats.sum}`,
    )
    lines.push(
      `api_request_duration_seconds_count{route="${escape(route)}"} ${stats.count}`,
    )
  }

  lines.push(
    '# HELP pipeline_freshness_seconds Seconds since the newest row per table.',
    '# TYPE pipeline_freshness_seconds gauge',
  )
  for (const row of gaps) {
    lines.push(
      `pipeline_freshness_seconds{table="${escape(row.table)}"} ${row.seconds}`,
    )
  }
  return lines.join('\n') + '\n'
}

export function onRequestMetrics({ request }: { request: Request }): void {
  starts.set(request, performance.now())
}

export function onAfterResponseMetrics({
  request,
  set,
}: {
  request: Request
  set: { status?: unknown }
}): void {
  const elapsed = (performance.now() - (starts.get(request) ?? performance.now())) / 1000
  const status = Number(set.status ?? 200)
  record(routeOf(request), Number.isFinite(status) ? status : 200, elapsed)
}

export const metrics = new Elysia({ name: 'metrics' }).get(
    '/metrics',
    async () =>
      new Response(render(await freshnessRows()), {
        headers: { 'content-type': 'text/plain; version=0.0.4; charset=utf-8' },
      }),
    {
      detail: {
        tags: ['health'],
        operationId: 'metrics.scrape',
        summary: 'Prometheus metrics',
        description:
          'API request counters, latency histogram and per-table data freshness. Scraped by Prometheus.',
      },
    },
  )
