#!/usr/bin/env node
'use strict'

const path = require('path')

const root = path.join(__dirname, '..')
const {
  createWindowScheduler,
  aggregateLatencyWindow,
  windowTime
} = require(root)

const FIVE_MINUTES = windowTime.WINDOW_INTERVAL_MS

function createLogs(count) {
  const logs = new Array(count)
  const base = windowTime.alignToInterval(Date.now())
  let seed = 0x87654321

  for (let index = 0; index < count; index += 1) {
    seed = (seed * 1664525 + 1013904223) >>> 0
    const random = seed / 4294967296
    logs[index] = {
      timestampMs: base - FIVE_MINUTES + Math.floor(random * FIVE_MINUTES),
      latencyMs: 4 + random * 160 + (index % 1201 === 0 ? 420 : 0)
    }
  }

  return logs
}

async function main() {
  let logs = createLogs(120000)
  const windowAt = windowTime.alignToInterval(Date.now())
  const scheduler = createWindowScheduler({
    jobId: 'memory-window-check',
    handler: () => aggregateLatencyWindow(logs, { field: 'latencyMs' })
  })

  const result = await scheduler.runAt(windowAt)
  if (result.status !== 'executed') {
    throw result.error || new Error(`window status was ${result.status}`)
  }

  logs = null
  await scheduler.close()

  if (global.gc) {
    global.gc()
    global.gc()
  }

  const memory = process.memoryUsage()
  process.stdout.write(JSON.stringify({
    rss: memory.rss,
    heapTotal: memory.heapTotal,
    heapUsed: memory.heapUsed,
    external: memory.external,
    arrayBuffers: memory.arrayBuffers
  }) + '\n')
}

main().catch((error) => {
  console.error(error && error.stack ? error.stack : error)
  process.exitCode = 1
})
