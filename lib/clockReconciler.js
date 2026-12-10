'use strict'

const {
  WINDOW_INTERVAL_MS,
  MAX_CATCH_UP_WINDOWS_AFTER_CLOCK_CHANGE,
  alignToInterval,
  getWindowKey
} = require('./windowTime')

function createClockReconciler(options) {
  options = options || {}

  const intervalMs = Number(options.intervalMs) > 0
    ? Number(options.intervalMs)
    : WINDOW_INTERVAL_MS
  const tickIntervalMs = Number(options.tickIntervalMs) > 0
    ? Number(options.tickIntervalMs)
    : 1000
  const defaultJumpThresholdMs = Math.max(5000, tickIntervalMs * 3)
  const jumpThresholdMs = Number(options.clockJumpThresholdMs) > 0
    ? Number(options.clockJumpThresholdMs)
    : defaultJumpThresholdMs
  const maxJumpWindows = options.maxCatchUpWindowsAfterJump === undefined ||
     options.maxCatchUpWindowsAfterJump === null
    ? MAX_CATCH_UP_WINDOWS_AFTER_CLOCK_CHANGE
    : Math.max(0, Math.floor(Number(options.maxCatchUpWindowsAfterJump)))
  const monotonicNow = typeof options.monotonicNow === 'function'
    ? options.monotonicNow
    : null

  let lastNow = null
  let lastMonotonic = null
  let lastPointAt = null

  function createCandidate(pointAt, reason) {
    return {
      reason,
      pointAt,
      windowStart: pointAt - intervalMs,
      windowEnd: pointAt,
      windowKey: getWindowKey(pointAt, intervalMs)
    }
  }

  function observe(timestampMs, monotonicMs) {
    const now = Number(timestampMs)
    if (!Number.isFinite(now)) {
      throw new RangeError('timestampMs must be a finite number')
    }

    const pointAt = alignToInterval(now, intervalMs)
    const monotonic = monotonicMs === undefined || monotonicMs === null
      ? (monotonicNow ? Number(monotonicNow()) : null)
      : Number(monotonicMs)
    const hasMonotonic = Number.isFinite(monotonic) &&
      lastMonotonic !== null &&
      Number.isFinite(lastMonotonic)

    if (lastNow === null) {
      lastNow = now
      lastMonotonic = Number.isFinite(monotonic) ? monotonic : null
      lastPointAt = pointAt
      return {
        type: 'start',
        now,
        pointAt,
        deltaMs: 0,
        clockErrorMs: 0,
        candidates: []
      }
    }

    const deltaMs = now - lastNow
    const monotonicDeltaMs = hasMonotonic ? monotonic - lastMonotonic : null
    const clockErrorMs = monotonicDeltaMs === null ? deltaMs : deltaMs - monotonicDeltaMs

    if (Math.abs(clockErrorMs) > jumpThresholdMs) {
      const direction = deltaMs > 0 ? 'forward' : 'backward'
      const candidates = maxJumpWindows > 0
        ? [createCandidate(pointAt, `${direction}-clock-correction`)]
        : []

      lastNow = now
      lastMonotonic = Number.isFinite(monotonic) ? monotonic : lastMonotonic
      lastPointAt = pointAt
      return {
        type: `${direction}-clock-jump`,
        direction,
        now,
        pointAt,
        deltaMs,
        monotonicDeltaMs,
        clockErrorMs,
        jumpThresholdMs,
        candidates
      }
    }

    if (pointAt > lastPointAt) {
      const candidates = []
      for (let point = lastPointAt + intervalMs; point <= pointAt; point += intervalMs) {
        candidates.push(createCandidate(point, 'missed-window'))
      }

      lastNow = now
      lastMonotonic = Number.isFinite(monotonic) ? monotonic : lastMonotonic
      lastPointAt = pointAt
      return {
        type: 'normal',
        now,
        pointAt,
        deltaMs,
        clockErrorMs,
        candidates
      }
    }

    if (pointAt < lastPointAt) {
      const candidates = maxJumpWindows > 0
        ? [createCandidate(pointAt, 'backward-clock-correction')]
        : []

      lastNow = now
      lastMonotonic = Number.isFinite(monotonic) ? monotonic : lastMonotonic
      lastPointAt = pointAt
      return {
        type: 'backward-clock-rewind',
        now,
        pointAt,
        deltaMs,
        clockErrorMs,
        candidates
      }
    }

    lastNow = now
    lastMonotonic = Number.isFinite(monotonic) ? monotonic : lastMonotonic
    return {
      type: 'normal',
      now,
      pointAt,
      deltaMs,
      clockErrorMs,
      candidates: []
    }
  }

  function reset() {
    lastNow = null
    lastMonotonic = null
    lastPointAt = null
  }

  return {
    observe,
    reset,
    getLastNow: () => lastNow,
    getLastPointAt: () => lastPointAt,
    config: {
      intervalMs,
      tickIntervalMs,
      jumpThresholdMs,
      maxJumpWindows,
      hasMonotonicClock: Boolean(monotonicNow)
    }
  }
}

module.exports = {
  createClockReconciler
}
