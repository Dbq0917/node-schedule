'use strict'

const WINDOW_INTERVAL_MS = 5 * 60 * 1000
const MINUTE_MS = 60 * 1000
const MAX_CATCH_UP_WINDOWS_AFTER_CLOCK_CHANGE = 1
const MAX_BACKWARD_GAP_MS = WINDOW_INTERVAL_MS

function toPositiveInteger(value, name) {
  const number = Number(value)
  if (!Number.isFinite(number) || number <= 0) {
    throw new RangeError(`${name} must be a positive finite number`)
  }
  return Math.floor(number)
}

function alignToInterval(timestampMs, intervalMs = WINDOW_INTERVAL_MS) {
  const interval = toPositiveInteger(intervalMs, 'intervalMs')
  const timestamp = Number(timestampMs)
  if (!Number.isFinite(timestamp)) {
    throw new RangeError('timestampMs must be a finite number')
  }
  return Math.floor(timestamp / interval) * interval
}

function getWindowBucket(timestampMs, intervalMs = WINDOW_INTERVAL_MS) {
  const interval = toPositiveInteger(intervalMs, 'intervalMs')
  return Math.floor(Number(timestampMs) / interval)
}

function getWindowKey(timestampMs, intervalMs = WINDOW_INTERVAL_MS) {
  return String(getWindowBucket(timestampMs, intervalMs))
}

function getWindowRange(timestampMs, intervalMs = WINDOW_INTERVAL_MS) {
  const interval = toPositiveInteger(intervalMs, 'intervalMs')
  const pointAt = alignToInterval(timestampMs, interval)

  return {
    windowKey: getWindowKey(pointAt, interval),
    pointAt,
    windowStart: pointAt - interval,
    windowEnd: pointAt,
    intervalMs: interval
  }
}

function alignToMinute(timestampMs) {
  return Math.floor(Number(timestampMs) / MINUTE_MS) * MINUTE_MS
}

function timestampsInSameMinute(firstTimestampMs, secondTimestampMs) {
  return alignToMinute(firstTimestampMs) === alignToMinute(secondTimestampMs)
}

module.exports = {
  WINDOW_INTERVAL_MS,
  MINUTE_MS,
  MAX_CATCH_UP_WINDOWS_AFTER_CLOCK_CHANGE,
  MAX_BACKWARD_GAP_MS,
  toPositiveInteger,
  alignToInterval,
  alignWindow: alignToInterval,
  getWindowBucket,
  getWindowKey,
  getWindowRange,
  alignToMinute,
  timestampsInSameMinute
}
