import { Elysia } from 'elysia'
import { cors } from '@elysiajs/cors'

import { alphaVantage } from './modules/alphaVantage'
import { crypto } from './modules/crypto'
import { equities } from './modules/equities'
import { forex } from './modules/forex'
import { health } from './modules/health'
import { errors } from './plugins/errors'
import { metrics, onAfterResponseMetrics, onRequestMetrics } from './plugins/metrics'
import { openapiPlugin } from './plugins/openapi'

export const app = new Elysia()
  .use(cors())
  .onRequest(onRequestMetrics)
  .onAfterResponse(onAfterResponseMetrics)
  .use(metrics)
  .use(openapiPlugin)
  .use(errors)
  .use(health)
  .use(alphaVantage)
  .use(crypto)
  .use(equities)
  .use(forex)
