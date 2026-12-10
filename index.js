'use strict';

const { cancelJob, rescheduleJob, scheduledJobs, scheduleJob, gracefulShutdown} = require('./lib/schedule')
const { Invocation, RecurrenceRule, Range} = require('./lib/Invocation')
const { Job } = require('./lib/Job')
const { createWindowScheduler, WindowScheduler } = require('./lib/windowScheduler')
const { scheduleWindowJob } = require('./lib/windowJob')
const { createMemoryWindowStore } = require('./lib/windowStore')
const { createClockReconciler } = require('./lib/clockReconciler')
const windowTime = require('./lib/windowTime')
const latencyAggregation = require('./lib/latencyAggregation')

module.exports = {
  Job,
  Invocation,
  Range,
  RecurrenceRule,
  cancelJob,
  rescheduleJob,
  scheduledJobs,
  scheduleJob,
  gracefulShutdown,
  createWindowScheduler,
  WindowScheduler,
  scheduleWindowJob,
  createMemoryWindowStore,
  createClockReconciler,
  windowTime,
  aggregateLatencies: latencyAggregation.summarizeLatencies,
  groupLatencyByMinute: latencyAggregation.groupLatencyByMinute,
  aggregateLatencyWindow: latencyAggregation.aggregateLatencyWindow,
}
