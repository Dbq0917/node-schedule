'use strict'

const DEFAULT_MAX_RECORDS = 20000
const DEFAULT_RETENTION_MS = 24 * 60 * 60 * 1000

function createMemoryWindowStore(options) {
  options = options || {}

  const maxRecords = Number(options.maxRecords) > 0
    ? Math.floor(Number(options.maxRecords))
    : DEFAULT_MAX_RECORDS
  const retentionMs = Number(options.retentionMs) > 0
    ? Number(options.retentionMs)
    : DEFAULT_RETENTION_MS
  const now = typeof options.now === 'function' ? options.now : Date.now
  const records = new Map()

  function prune() {
    const cutoff = now() - retentionMs
    records.forEach((record, key) => {
      const retainedAt = record && (record.committedAt || record.claimedAt)
      if (record && record.status === 'committed' && Number.isFinite(retainedAt) && retainedAt < cutoff) {
        records.delete(key)
      }
    })

    while (records.size > maxRecords) {
      const oldestKey = records.keys().next().value
      if (oldestKey === undefined) {
        break
      }
      records.delete(oldestKey)
    }
  }

  return {
    claim(key, metadata) {
      const existing = records.get(key)
      if (existing && existing.status === 'committed') {
        return false
      }
      if (existing && existing.status === 'claimed') {
        return false
      }

      const previousAttempts = existing && Number(existing.attempts)
        ? Number(existing.attempts)
        : 0
      records.set(key, Object.assign({
        status: 'claimed',
        attempts: previousAttempts + 1,
        claimedAt: now()
      }, metadata || {}))
      prune()
      return true
    },

    commit(key, metadata) {
      const existing = records.get(key) || {}
      records.set(key, Object.assign({}, existing, metadata || {}, {
        status: 'committed',
        committedAt: now()
      }))
      prune()
      return records.get(key)
    },

    release(key) {
      records.delete(key)
    },

    get(key) {
      return records.get(key) || null
    },

    hasCommitted(key) {
      const record = records.get(key)
      return Boolean(record && record.status === 'committed')
    },

    size() {
      return records.size
    },

    clear() {
      records.clear()
    }
  }
}

module.exports = {
  createMemoryWindowStore
}
