'use strict'

const EventEmitter = require('events')
const {
  WINDOW_INTERVAL_MS,
  getWindowRange
} = require('./windowTime')
const { createMemoryWindowStore } = require('./windowStore')
const { createClockReconciler } = require('./clockReconciler')

function createWindowScheduler(options) {
  options = options || {}

  if (typeof options.handler !== 'function') {
    throw new TypeError('options.handler must be a function')
  }

  const intervalMs = Number(options.intervalMs) > 0
    ? Number(options.intervalMs)
    : WINDOW_INTERVAL_MS
  const jobId = options.jobId || 'inference-gateway-latency'
  const nowFn = typeof options.now === 'function' ? options.now : Date.now
  const monotonicNowFn = typeof options.monotonicNow === 'function'
    ? options.monotonicNow
    : () => {
      const highResolutionTime = process.hrtime()
      return highResolutionTime[0] * 1000 + highResolutionTime[1] / 1000000
    }
  const tickIntervalMs = Number(options.tickIntervalMs) > 0
    ? Number(options.tickIntervalMs)
    : 1000
  const store = options.store || createMemoryWindowStore(options.store || {})
  const reconciler = createClockReconciler({
    intervalMs,
    tickIntervalMs,
    clockJumpThresholdMs: options.clockJumpThresholdMs,
    maxCatchUpWindowsAfterJump: options.maxCatchUpWindowsAfterJump,
    monotonicNow: monotonicNowFn
  })

  const emitter = new EventEmitter()
  const activeExecutions = new Map()
  let intervalHandle = null
  let closed = false
  let queue = Promise.resolve()
  const stats = {
    ticks: 0,
    candidates: 0,
    executed: 0,
    skipped: 0,
    failed: 0,
    clockJumps: 0
  }

  function candidateFromPoint(pointAt, reason) {
    const range = getWindowRange(pointAt, intervalMs)
    return Object.assign({}, range, { reason })
  }

  function contextFor(candidate) {
    return Object.assign({
      jobId,
      intervalMs,
      idempotencyKey: `${jobId}:${candidate.windowKey}`
    }, candidate)
  }

  function emitError(error, metadata) {
    if (emitter.listenerCount('error') > 0) {
      emitter.emit('error', error, metadata)
    }
  }

  function executeCandidate(candidate) {
    const context = contextFor(candidate)
    const idempotencyKey = context.idempotencyKey

    if (activeExecutions.has(idempotencyKey)) {
      return activeExecutions.get(idempotencyKey)
    }

    const execution = Promise.resolve()
      .then(() => store.claim(idempotencyKey, {
        jobId,
        windowKey: candidate.windowKey,
        pointAt: candidate.pointAt,
        windowStart: candidate.windowStart,
        reason: candidate.reason
      }))
      .then((claimed) => {
        if (!claimed) {
          stats.skipped += 1
          emitter.emit('skip', { key: idempotencyKey, context })
          return {
            status: 'skipped',
            key: idempotencyKey,
            context
          }
        }

        emitter.emit('claim', { key: idempotencyKey, context })
        const startedAt = nowFn()

        return Promise.resolve()
          .then(() => options.handler(context))
          .then((result) => {
            if (typeof options.publish === 'function') {
              return Promise.resolve(options.publish(result, context)).then(() => result)
            }
            return result
          })
          .then((result) => Promise.resolve(store.commit(idempotencyKey, {
            jobId,
            windowKey: candidate.windowKey,
            pointAt: candidate.pointAt,
            windowStart: candidate.windowStart,
            durationMs: nowFn() - startedAt
          })).then(() => {
            stats.executed += 1
            emitter.emit('run', { key: idempotencyKey, context, result })
            return {
              status: 'executed',
              key: idempotencyKey,
              context,
              result
            }
          }))
      })
      .catch((error) => {
        stats.failed += 1
        emitError(error, { key: idempotencyKey, context })

        if (typeof options.onError === 'function') {
          try {
            options.onError(error, context)
          } catch (callbackError) {
            emitError(callbackError, {
              source: 'onError',
              key: idempotencyKey,
              context
            })
          }
        }

        return Promise.resolve(store.release(idempotencyKey))
          .catch(() => undefined)
          .then(() => ({
            status: 'failed',
            key: idempotencyKey,
            context,
            error
          }))
      })

    activeExecutions.set(idempotencyKey, execution)
    execution.then(
      () => activeExecutions.delete(idempotencyKey),
      () => activeExecutions.delete(idempotencyKey)
    )
    return execution
  }

  function enqueue(candidate) {
    const nextExecution = queue.then(
      () => executeCandidate(candidate),
      () => executeCandidate(candidate)
    )
    queue = nextExecution.then(() => undefined, () => undefined)
    return nextExecution
  }

  function tick(nowMs, tickOptions) {
    if (closed) {
      return Promise.resolve({ type: 'closed', candidates: [], results: [] })
    }

    stats.ticks += 1
    const currentNow = nowMs === undefined ? nowFn() : Number(nowMs)
    const observation = reconciler.observe(currentNow, monotonicNowFn())

    if (/jump|rewind/.test(observation.type)) {
      stats.clockJumps += 1
      emitter.emit('clock-jump', observation)
    }

    let candidates = observation.candidates
    if (observation.type === 'start' && tickOptions && tickOptions.runCurrent) {
      candidates = [candidateFromPoint(observation.pointAt, 'initial-current-window')]
    }

    stats.candidates += candidates.length
    return Promise.all(candidates.map(enqueue)).then((results) => ({
      observation,
      results
    }))
  }

  function runAt(timestampMs, reason) {
    if (closed) {
      return Promise.resolve({ status: 'closed' })
    }

    const currentTimestamp = timestampMs === undefined ? nowFn() : timestampMs
    const candidate = candidateFromPoint(currentTimestamp, reason || 'external-trigger')
    stats.candidates += 1
    return enqueue(candidate)
  }

  function start() {
    if (intervalHandle !== null) {
      return emitter
    }

    closed = false
    intervalHandle = setInterval(() => {
      Promise.resolve()
        .then(() => tick())
        .catch((error) => emitError(error, { source: 'tick' }))
    }, tickIntervalMs)

    tick(undefined, { runCurrent: Boolean(options.runCurrentOnStart) })
      .catch((error) => emitError(error, { source: 'initial-tick' }))

    return emitter
  }

  function stop() {
    if (intervalHandle !== null) {
      clearInterval(intervalHandle)
      intervalHandle = null
    }
    return emitter
  }

  function close() {
    stop()
    closed = true
    return queue.then(() => ({
      stats: getStats()
    }))
  }

  function getStats() {
    return Object.assign({}, stats, {
      storeSize: typeof store.size === 'function' ? store.size() : 0,
      activeExecutions: activeExecutions.size
    })
  }

  const scheduler = Object.assign(emitter, {
    tick,
    runAt,
    start,
    stop,
    close,
    getStats,
    store,
    reconciler
  })

  return scheduler
}

module.exports = {
  createWindowScheduler,
  WindowScheduler: createWindowScheduler
}
