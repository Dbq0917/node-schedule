#!/usr/bin/env node
'use strict'

const assert = require('assert')
const path = require('path')
const { spawnSync } = require('child_process')
const { performance } = require('perf_hooks')

const root = path.join(__dirname, '..')
const {
  createWindowScheduler,
  createClockReconciler,
  windowTime,
  aggregateLatencies,
  aggregateLatencyWindow,
  scheduleWindowJob
} = require(root)

const FIVE_MINUTES = windowTime.WINDOW_INTERVAL_MS
const FIXED_BOUNDARY = Date.UTC(2026, 0, 1, 2, 0)
const WINDOW_AT = windowTime.alignToInterval(Date.now())

function checkSixMachineTimezones() {
  const code = [
    'const { windowTime } = require(' + JSON.stringify(path.join(root, 'index.js')) + ');',
    'const at = Number(process.env.WINDOW_AT);',
    'const range = windowTime.getWindowRange(at);',
    'process.stdout.write(JSON.stringify({ tz: process.env.TZ, range, local: new Date(at).toString() }));'
  ].join('\n')

  const timezones = [
    'Asia/Shanghai', 'Asia/Shanghai', 'Asia/Shanghai', 'Asia/Shanghai',
    'UTC', 'UTC'
  ]
  const reports = timezones.map((timezone) => {
    const result = spawnSync(process.execPath, ['-e', code], {
      cwd: root,
      env: Object.assign({}, process.env, {
        TZ: timezone,
        WINDOW_AT: String(WINDOW_AT)
      }),
      encoding: 'utf8'
    })
    if (result.status !== 0) {
      throw new Error(`TZ check failed for ${timezone}: ${result.stderr || result.stdout}`)
    }
    return JSON.parse(result.stdout)
  })

  const keys = new Set(reports.map((report) => report.range.windowKey))
  const points = new Set(reports.map((report) => report.range.pointAt))
  assert.strictEqual(keys.size, 1, 'window keys must match across TZ=Asia/Shanghai and TZ=UTC')
  assert.strictEqual(points.size, 1, 'canonical point timestamps must match across machines')

  reports.forEach((report) => {
    console.log(`  ${report.tz.padEnd(13)} ${report.local} -> key=${report.range.windowKey} point=${new Date(report.range.pointAt).toISOString()}`)
  })
  console.log('[ok] six processes share one UTC window key and minute-aligned timestamp')
}

async function verifyDuplicateStorm() {
  let calculations = 0
  const scheduler = createWindowScheduler({
    jobId: 'verify-duplicate-storm',
    handler: async () => {
      calculations += 1
      await new Promise((resolve) => setImmediate(resolve))
      return { processed: true }
    }
  })

  const results = await Promise.all(
    Array.from({ length: 726 }, () => scheduler.runAt(WINDOW_AT, 'forward-clock-storm'))
  )

  assert.strictEqual(calculations, 1, '726 triggers must calculate the window once')
  assert.strictEqual(results.filter((result) => result.status === 'executed').length, 1)
  assert.strictEqual(results.filter((result) => result.status === 'skipped').length, 725)
  await scheduler.close()
  console.log('[ok] 726 duplicate triggers produced exactly one calculation and one committed window')
}

function verifyClockPolicies() {
  const forward = createClockReconciler({ tickIntervalMs: 1000 })
  forward.observe(Date.UTC(2026, 0, 1, 1, 59, 40))
  const forwardJump = forward.observe(Date.UTC(2026, 0, 1, 2, 0, 10))
  assert.strictEqual(forwardJump.candidates.length, 1)
  assert.strictEqual(forwardJump.candidates[0].pointAt, FIXED_BOUNDARY)

  const backward = createClockReconciler({ tickIntervalMs: 1000 })
  const oldClock = Date.UTC(2026, 0, 1, 3, 0)
  backward.observe(oldClock)
  const backwardJump = backward.observe(oldClock - 60 * 60 * 1000)
  assert.strictEqual(backwardJump.candidates.length, 1)
  assert.strictEqual(backwardJump.candidates[0].pointAt, FIXED_BOUNDARY)
  assert.ok(
    backward.config.tickIntervalMs <= windowTime.MAX_BACKWARD_GAP_MS,
    'watchdog interval must keep recovery gap under 300000ms'
  )
  console.log('[ok] forward/backward corrections enqueue at most the nearest window')
}

function verifyBackwardWatchdog() {
  return new Promise((resolve, reject) => {
    const base = WINDOW_AT
    let currentClock = base + 60 * 60 * 1000
    const points = []
    const scheduler = createWindowScheduler({
      jobId: 'verify-backward-watchdog',
      now: () => currentClock,
      tickIntervalMs: 20,
      clockJumpThresholdMs: 5000,
      handler: (context) => points.push(context.pointAt)
    })
    const startedAt = Date.now()
    scheduler.start()

    setTimeout(() => {
      currentClock = base
    }, 60)

    setTimeout(() => {
      try {
        assert.deepStrictEqual(points, [base])
        assert.ok(Date.now() - startedAt < windowTime.MAX_BACKWARD_GAP_MS)
        scheduler.close().then(resolve, reject)
      } catch (error) {
        scheduler.close().then(() => reject(error), reject)
      }
    }, 260)
  })
}

function sleep(delayMs) {
  return new Promise((resolve) => setTimeout(resolve, delayMs))
}

async function verifyNodeScheduleAdapter() {
  let adapterCalculations = 0
  const scheduler = scheduleWindowJob({
    jobId: 'verify-node-schedule-adapter',
    spec: '* * * * * *',
    tickIntervalMs: 60000,
    handler: () => {
      adapterCalculations += 1
    }
  })

  try {
    await sleep(1300)
  } finally {
    scheduler.job.cancel()
    await scheduler.close()
  }

  assert.ok(adapterCalculations >= 1, 'node-schedule cron must invoke the window adapter')
  assert.ok(adapterCalculations <= 2, 'one-second triggers must collapse into five-minute keys')
  assert.strictEqual(scheduler.getStats().executed, adapterCalculations)
  console.log(`[ok] node-schedule adapter wired ${adapterCalculations} guarded window calculation(s)`)
}

function createLogs(count) {
  const logs = new Array(count)
  let seed = 0x12345678
  for (let index = 0; index < count; index += 1) {
    seed = (seed * 1664525 + 1013904223) >>> 0
    const random = seed / 4294967296
    logs[index] = {
      timestampMs: WINDOW_AT - FIVE_MINUTES + Math.floor(random * FIVE_MINUTES),
      latencyMs: 4 + random * 160 + (index % 1201 === 0 ? 420 : 0)
    }
  }
  return logs
}

function baselineP99(logs) {
  const values = logs.map((log) => log.latencyMs).sort((first, second) => first - second)
  return values[Math.ceil(0.99 * logs.length) - 1]
}

function baselineAggregation(logs) {
  const values = logs.map((log) => log.latencyMs)
  values.sort((first, second) => first - second)
  let sumMs = 0
  for (let index = 0; index < values.length; index += 1) {
    sumMs += values[index]
  }
  return {
    avgMs: sumMs / values.length,
    p99Ms: values[Math.ceil(0.99 * values.length) - 1]
  }
}

function medianDuration(fn, iterations) {
  const samples = []
  for (let iteration = 0; iteration < iterations; iteration += 1) {
    const started = performance.now()
    fn()
    samples.push(performance.now() - started)
  }
  samples.sort((first, second) => first - second)
  return samples[Math.floor(samples.length / 2)]
}

function verifyAggregationPerformance() {
  const logs = createLogs(120000)
  const expectedP99 = baselineP99(logs)
  const windowResult = aggregateLatencyWindow(logs)
  assert.strictEqual(windowResult.overall.count, 120000)
  assert.strictEqual(windowResult.overall.p99Ms, expectedP99)
  assert.strictEqual(windowResult.points.length, 5)

  for (let warmup = 0; warmup < 5; warmup += 1) {
    aggregateLatencies(logs, { field: 'latencyMs' })
    aggregateLatencyWindow(logs)
  }

  const overallMedianMs = medianDuration(() => {
    aggregateLatencies(logs, { field: 'latencyMs' })
  }, 31)
  const fullRoundMedianMs = medianDuration(() => {
    aggregateLatencyWindow(logs)
  }, 31)
  const baselineMedianMs = medianDuration(() => {
    baselineAggregation(logs)
  }, 21)

  console.log(`[bench] naive map/sort baseline median=${baselineMedianMs.toFixed(2)}ms`)
  console.log(`[bench] 120000 records: overall median=${overallMedianMs.toFixed(2)}ms`)
  console.log(`[bench] 120000 records with five minute points: median=${fullRoundMedianMs.toFixed(2)}ms`)
  assert.ok(
    fullRoundMedianMs <= 70,
    `full aggregation median ${fullRoundMedianMs.toFixed(2)}ms exceeds 70ms target`
  )
  console.log('[ok] aggregation correctness and 70ms target pass')
}

function verifyMemoryGuard() {
  const result = spawnSync(process.execPath, [
    '--expose-gc',
    path.join(__dirname, 'memory-window-check.cjs')
  ], {
    cwd: root,
    encoding: 'utf8'
  })

  if (result.status !== 0) {
    throw new Error(`memory check failed: ${result.stderr || result.stdout}`)
  }

  const reportLine = result.stdout.trim().split(/\r?\n/).pop()
  const report = JSON.parse(reportLine)
  const rssMb = report.rss / (1024 * 1024)
  const heapUsedMb = report.heapUsed / (1024 * 1024)
  console.log(`[mem] isolated one-round rss=${rssMb.toFixed(1)}MB heapUsed=${heapUsedMb.toFixed(1)}MB`)
  assert.ok(report.rss < 180 * 1024 * 1024, `RSS ${rssMb.toFixed(1)}MB exceeds 180MB guard`)
  console.log('[ok] one 120000-record round stays below the 180MB resident guard')
}

async function main() {
  console.log('Window gateway verification')
  checkSixMachineTimezones()
  verifyClockPolicies()
  await verifyBackwardWatchdog()
  await verifyDuplicateStorm()
  await verifyNodeScheduleAdapter()
  verifyAggregationPerformance()
  verifyMemoryGuard()
  console.log('WINDOW_GATEWAY_VERIFY_OK')
}

main().catch((error) => {
  console.error('WINDOW_GATEWAY_VERIFY_FAILED')
  console.error(error && error.stack ? error.stack : error)
  process.exitCode = 1
})
