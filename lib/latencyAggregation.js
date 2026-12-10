'use strict'

const { MINUTE_MS } = require('./windowTime')

const DEFAULT_LATENCY_FIELDS = ['latencyMs', 'latency', 'durationMs', 'elapsedMs']
const DEFAULT_TIMESTAMP_FIELDS = ['timestampMs', 'ts', 'timestamp', 'time', 'at']

function readLatency(record, field) {
  if (typeof record === 'number') {
    return record
  }
  if (record === null || record === undefined) {
    return NaN
  }
  if (typeof record === 'string') {
    return Number(record)
  }
  if (field) {
    const value = record[field]
    return value === undefined || value === null ? NaN : Number(value)
  }
  for (let i = 0; i < DEFAULT_LATENCY_FIELDS.length; i += 1) {
    const name = DEFAULT_LATENCY_FIELDS[i]
    if (record[name] !== undefined && record[name] !== null) {
      return Number(record[name])
    }
  }
  return NaN
}

function readTimestamp(record, options) {
  if (typeof record === 'number') {
    return record
  }
  if (record instanceof Date) {
    return record.getTime()
  }
  if (!record || typeof record !== 'object') {
    return NaN
  }
  if (record.timestamp instanceof Date) {
    return record.timestamp.getTime()
  }

  const fields = options.timestampFields || DEFAULT_TIMESTAMP_FIELDS
  for (let i = 0; i < fields.length; i += 1) {
    const value = record[fields[i]]
    if (value !== undefined && value !== null) {
      const timestamp = typeof value === 'string' ? Date.parse(value) : Number(value)
      if (Number.isFinite(timestamp)) {
        return timestamp
      }
    }
  }
  return NaN
}

function percentile(sortedValues, ratio) {
  if (sortedValues.length === 0) {
    return 0
  }
  const rank = Math.ceil(ratio * sortedValues.length)
  const index = Math.min(sortedValues.length - 1, Math.max(0, rank - 1))
  return sortedValues[index]
}

function summarizeLatencies(values, options) {
  options = options || {}

  const source = Array.isArray(values) || ArrayBuffer.isView(values) ? values : []
  const totalCount = source.length
  const samples = new Float64Array(totalCount)

  let count = 0
  let invalidCount = 0
  let sumMs = 0
  let minMs = Infinity
  let maxMs = -Infinity

  for (let i = 0; i < totalCount; i += 1) {
    const latencyMs = readLatency(source[i], options.field)
    if (!Number.isFinite(latencyMs)) {
      invalidCount += 1
      continue
    }

    samples[count] = latencyMs
    count += 1
    sumMs += latencyMs
    if (latencyMs < minMs) {
      minMs = latencyMs
    }
    if (latencyMs > maxMs) {
      maxMs = latencyMs
    }
  }

  const sortedValues = count === totalCount ? samples : samples.subarray(0, count)
  sortedValues.sort()

  return {
    count,
    totalCount,
    invalidCount,
    sumMs,
    avgMs: count > 0 ? sumMs / count : 0,
    minMs: count > 0 ? minMs : 0,
    maxMs: count > 0 ? maxMs : 0,
    p50Ms: percentile(sortedValues, 0.5),
    p90Ms: percentile(sortedValues, 0.9),
    p95Ms: percentile(sortedValues, 0.95),
    p99Ms: percentile(sortedValues, 0.99),
    p999Ms: percentile(sortedValues, 0.999)
  }
}

function groupLatencyByMinute(records, options) {
  options = options || {}
  const groups = new Map()

  for (let i = 0; i < records.length; i += 1) {
    const record = records[i]
    const timestampMs = readTimestamp(record, options)
    if (!Number.isFinite(timestampMs)) {
      continue
    }

    const minuteAt = Math.floor(timestampMs / MINUTE_MS) * MINUTE_MS
    let group = groups.get(minuteAt)
    if (!group) {
      group = { minuteAt, values: [] }
      groups.set(minuteAt, group)
    }

    const latencyMs = readLatency(record, options.field)
    if (Number.isFinite(latencyMs)) {
      group.values.push(latencyMs)
    }
  }

  return Array.from(groups.values())
    .sort((first, second) => first.minuteAt - second.minuteAt)
    .map((group) => Object.assign({
      minuteAt: group.minuteAt
    }, summarizeLatencies(group.values, options)))
}

function aggregateLatencyWindow(records, options) {
  options = options || {}
  return {
    overall: summarizeLatencies(records, options),
    points: groupLatencyByMinute(records, options)
  }
}

module.exports = {
  readLatency,
  readTimestamp,
  percentile,
  summarizeLatencies,
  groupLatencyByMinute,
  aggregateLatencyWindow
}
