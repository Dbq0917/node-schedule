'use strict'

const test = require('tape')
const schedule = require('..')

const {
  createWindowScheduler,
  createClockReconciler,
  windowTime,
  aggregateLatencies,
  groupLatencyByMinute,
  scheduleWindowJob
} = schedule

const FIVE_MINUTES = windowTime.WINDOW_INTERVAL_MS
const BOUNDARY = Date.UTC(2026, 0, 1, 2, 0, 0)

function windowKeyAt(timestamp) {
  return windowTime.getWindowKey(timestamp)
}

test('window keys are stable UTC buckets across machine timezones', (t) => {
  t.plan(5)

  const sharedInstant = Date.UTC(2026, 0, 15, 2, 0)
  const range = windowTime.getWindowRange(sharedInstant)
  const machines = [
    { name: 'cst-1', timezone: 'Asia/Shanghai', localTime: '10:00' },
    { name: 'cst-2', timezone: 'Asia/Shanghai', localTime: '10:00' },
    { name: 'cst-3', timezone: 'Asia/Shanghai', localTime: '10:00' },
    { name: 'cst-4', timezone: 'Asia/Shanghai', localTime: '10:00' },
    { name: 'utc-1', timezone: 'UTC', localTime: '02:00' },
    { name: 'utc-2', timezone: 'UTC', localTime: '02:00' }
  ].map((machine) => Object.assign({}, machine, { at: sharedInstant }))

  const keys = new Set(machines.map((machine) => windowTime.getWindowRange(machine.at).windowKey))
  const points = new Set(machines.map((machine) => windowTime.getWindowRange(machine.at).pointAt))

  t.equal(range.windowKey, windowKeyAt(sharedInstant))
  t.equal(range.pointAt, sharedInstant)
  t.equal(range.windowStart, sharedInstant - FIVE_MINUTES)
  t.equal(keys.size, 1, 'all six processes use one window key')
  t.equal(points.size, 1, 'all six processes emit one canonical timestamp')
})

test('explicit timezone keeps the same two-o-clock rule aligned', (t) => {
  t.plan(3)

  const base = new Date(Date.UTC(2026, 11, 10, 16, 0))

  function nextTwoOclock(timezone) {
    const rule = new schedule.RecurrenceRule()
    rule.hour = 2
    rule.minute = 0
    rule.second = 0
    rule.tz = timezone
    return rule.nextInvocationDate(base)
  }

  const shanghaiRuleOnCstHost = nextTwoOclock('Asia/Shanghai')
  const shanghaiRuleOnUtcHost = nextTwoOclock('Asia/Shanghai')
  const utcLocalRule = nextTwoOclock('Etc/UTC')

  t.equal(shanghaiRuleOnCstHost.getTime(), Date.UTC(2026, 11, 10, 18, 0))
  t.equal(shanghaiRuleOnUtcHost.getTime(), shanghaiRuleOnCstHost.getTime())
  t.notEqual(utcLocalRule.getTime(), shanghaiRuleOnCstHost.getTime())
})

test('clock reconciliation allows at most one nearest window after a jump', (t) => {
  t.plan(8)

  const forwardReconciler = createClockReconciler({ tickIntervalMs: 1000 })
  const beforeForwardJump = Date.UTC(2026, 0, 1, 1, 59, 40)
  const startObservation = forwardReconciler.observe(beforeForwardJump)
  t.equal(startObservation.type, 'start')

  const afterForwardJump = beforeForwardJump + 30 * 1000
  const forwardObservation = forwardReconciler.observe(afterForwardJump)
  t.equal(forwardObservation.type, 'forward-clock-jump')
  t.equal(forwardObservation.candidates.length, 1)
  t.equal(forwardObservation.candidates[0].pointAt, Date.UTC(2026, 0, 1, 2, 0))
  t.equal(forwardReconciler.observe(afterForwardJump).candidates.length, 0)

  const backwardReconciler = createClockReconciler({ tickIntervalMs: 1000 })
  const oldClock = Date.UTC(2026, 0, 1, 3, 0)
  backwardReconciler.observe(oldClock)

  const backwardObservation = backwardReconciler.observe(oldClock - 60 * 60 * 1000)
  t.equal(backwardObservation.type, 'backward-clock-jump')
  t.equal(backwardObservation.candidates.length, 1)
  t.equal(backwardObservation.candidates[0].pointAt, Date.UTC(2026, 0, 1, 2, 0))
  t.end()
})

test('726 duplicate triggers calculate one five-minute window once', (t) => {
  t.plan(4)

  let calculations = 0
  const scheduler = createWindowScheduler({
    jobId: 'duplicate-trigger-test',
    handler: (context) => {
      calculations += 1
      return { windowKey: context.windowKey }
    }
  })

  const triggers = []
  for (let index = 0; index < 726; index += 1) {
    triggers.push(scheduler.runAt(BOUNDARY, 'clock-storm'))
  }

  Promise.all(triggers).then((results) => {
    const executed = results.filter((result) => result.status === 'executed').length
    const skipped = results.filter((result) => result.status === 'skipped').length

    t.equal(calculations, 1)
    t.equal(executed, 1)
    t.equal(skipped, 725)
    t.equal(scheduler.getStats().storeSize, 1)
    return scheduler.close()
  }).then(() => t.end()).catch((error) => {
    t.error(error)
    t.end()
  })
})

test('normal advancement runs missed windows in order without repeats', (t) => {
  t.plan(5)

  const seenKeys = []
  let monotonicMs = 0
  const scheduler = createWindowScheduler({
    jobId: 'normal-advancement-test',
    monotonicNow: () => monotonicMs,
    handler: (context) => {
      seenKeys.push(context.windowKey)
      return context.windowKey
    }
  })

  Promise.resolve()
    .then(() => scheduler.tick(BOUNDARY))
    .then(() => {
      monotonicMs += FIVE_MINUTES
      return scheduler.tick(BOUNDARY + FIVE_MINUTES)
    })
    .then(() => {
      monotonicMs += 2 * FIVE_MINUTES
      return scheduler.tick(BOUNDARY + 3 * FIVE_MINUTES)
    })
    .then(() => scheduler.tick(BOUNDARY + 3 * FIVE_MINUTES))
    .then(() => {
      t.deepEqual(seenKeys, [
        windowKeyAt(BOUNDARY + FIVE_MINUTES),
        windowKeyAt(BOUNDARY + 2 * FIVE_MINUTES),
        windowKeyAt(BOUNDARY + 3 * FIVE_MINUTES)
      ])
      t.equal(scheduler.getStats().executed, 3)
      t.equal(scheduler.getStats().skipped, 0)
      t.equal(scheduler.getStats().failed, 0)
      t.equal(
        scheduler.store.hasCommitted(`normal-advancement-test:${windowKeyAt(BOUNDARY + 2 * FIVE_MINUTES)}`),
        true
      )
      return scheduler.close()
    })
    .then(() => t.end())
    .catch((error) => {
      t.error(error)
      t.end()
    })
})

test('failed window releases its claim and retries once', (t) => {
  t.plan(3)

  let attempts = 0
  const scheduler = createWindowScheduler({
    jobId: 'failure-retry-test',
    handler: () => {
      attempts += 1
      if (attempts === 1) {
        throw new Error('temporary aggregation failure')
      }
      return 'aggregated'
    }
  })

  scheduler.runAt(BOUNDARY)
    .then((firstResult) => {
      t.equal(firstResult.status, 'failed')
      return scheduler.runAt(BOUNDARY)
    })
    .then((secondResult) => {
      t.equal(secondResult.status, 'executed')
      t.equal(attempts, 2)
      return scheduler.close()
    })
    .then(() => t.end())
    .catch((error) => {
      t.error(error)
      t.end()
    })
})

test('publish runs once after the single calculation and receives canonical context', (t) => {
  t.plan(4)

  let calculations = 0
  let publishes = 0
  let publishedContext = null
  const scheduler = createWindowScheduler({
    jobId: 'publish-test',
    handler: () => {
      calculations += 1
      return { latencyP99Ms: 42 }
    },
    publish: (point, context) => {
      publishes += 1
      publishedContext = context
      t.equal(point.latencyP99Ms, 42)
    }
  })

  scheduler.runAt(BOUNDARY)
    .then(() => scheduler.runAt(BOUNDARY))
    .then(() => {
      t.equal(calculations, 1)
      t.equal(publishes, 1)
      t.equal(publishedContext.pointAt, BOUNDARY)
      return scheduler.close()
    })
    .then(() => t.end())
    .catch((error) => {
      t.error(error)
      t.end()
    })
})

test('watchdog tick recovers a one-hour backward correction', (t) => {
  t.plan(3)

  const base = windowTime.alignToInterval(Date.now())
  let wallClock = base + 60 * 60 * 1000
  let monotonicMs = 0
  const recoveredPoints = []
  const scheduler = createWindowScheduler({
    jobId: 'backward-watch-test',
    now: () => wallClock,
    tickIntervalMs: 20,
    clockJumpThresholdMs: 5000,
    monotonicNow: () => monotonicMs,
    handler: (context) => {
      recoveredPoints.push(context.pointAt)
    }
  })

  scheduler.tick(wallClock)
    .then(() => {
      monotonicMs += 20
      return scheduler.tick(wallClock)
    })
    .then(() => {
      monotonicMs += 20
      wallClock = base
      return scheduler.tick(wallClock)
    })
    .then((result) => {
      t.equal(result.observation.type, 'backward-clock-jump')
      t.deepEqual(recoveredPoints, [base])
      t.equal(scheduler.getStats().clockJumps, 1)
      return scheduler.close()
    })
    .then(() => t.end())
    .catch((error) => {
      t.error(error)
      t.end()
    })
})

test('scheduleWindowJob feeds node-schedule fire dates into one idempotent window', (t) => {
  t.plan(3)

  let calculations = 0
  const scheduler = scheduleWindowJob({
    jobId: 'adapter-wiring-test',
    spec: new Date(Date.now() + 60000),
    startWatchdog: false,
    handler: () => {
      calculations += 1
    }
  })

  t.ok(scheduler.job)
  const fireDate = new Date(BOUNDARY)
  const firstTrigger = scheduler.job.job(fireDate)
  const secondTrigger = scheduler.job.job(fireDate)

  Promise.all([firstTrigger, secondTrigger])
    .then(() => {
      t.equal(calculations, 1)
      t.equal(scheduler.getStats().skipped, 1)
      scheduler.job.cancel()
      return scheduler.close()
    })
    .then(() => t.end())
    .catch((error) => {
      t.error(error)
      scheduler.job.cancel()
      scheduler.close().then(() => t.end())
    })
})

test('latency aggregation matches sorted percentiles for 120000 records', (t) => {
  t.plan(8)

  const count = 120000
  const records = new Array(count)
  let seed = 20261211

  for (let index = 0; index < count; index += 1) {
    seed = (seed * 1664525 + 1013904223) >>> 0
    const random = seed / 4294967296
    records[index] = {
      timestampMs: BOUNDARY - FIVE_MINUTES + Math.floor(random * FIVE_MINUTES),
      latencyMs: 5 + random * 180 + (index % 1201 === 0 ? 420 : 0)
    }
  }

  const summary = aggregateLatencies(records, { field: 'latencyMs' })
  const sortedLatencies = records.map((record) => record.latencyMs).sort((a, b) => a - b)
  const expectedAverage = sortedLatencies.reduce((sum, value) => sum + value, 0) / count
  const expectedP99 = sortedLatencies[Math.ceil(0.99 * count) - 1]
  const minutePoints = groupLatencyByMinute(records, { field: 'latencyMs' })

  t.equal(summary.count, count)
  t.equal(summary.invalidCount, 0)
  t.ok(Math.abs(summary.avgMs - expectedAverage) < 1e-6)
  t.equal(summary.p50Ms, sortedLatencies[Math.ceil(0.5 * count) - 1])
  t.equal(summary.p95Ms, sortedLatencies[Math.ceil(0.95 * count) - 1])
  t.equal(summary.p99Ms, expectedP99)
  t.equal(minutePoints.length, 5)
  t.equal(minutePoints.every((point) => point.count > 0), true)
  t.end()
})
