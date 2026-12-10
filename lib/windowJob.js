'use strict'

const schedule = require('./schedule')
const { createWindowScheduler } = require('./windowScheduler')

function scheduleWindowJob(options) {
  options = options || {}

  if (typeof options.handler !== 'function') {
    throw new TypeError('options.handler must be a function')
  }

  const scheduler = createWindowScheduler(options)
  const spec = options.spec || '*/5 * * * *'
  const timezone = options.timezone || options.tz
  const scheduleSpec = timezone ? { rule: spec, tz: timezone } : spec

  const job = schedule.scheduleJob(scheduleSpec, function (fireDate) {
    const timestamp = fireDate instanceof Date ? fireDate.getTime() : Number(fireDate)
    return scheduler.runAt(timestamp, 'node-schedule-fire')
  })

  if (job === null) {
    throw new Error('Unable to schedule window job')
  }

  scheduler.job = job

  if (options.startWatchdog !== false) {
    scheduler.start()
  }

  return scheduler
}

module.exports = {
  scheduleWindowJob
}
