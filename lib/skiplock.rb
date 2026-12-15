require 'fileutils'
require 'active_job'
require 'active_job/queue_adapters/skiplock_adapter'
require 'active_record'
require 'skiplock/record'
require 'skiplock/counter'
require 'skiplock/cron'
require 'skiplock/extension'
require 'skiplock/job'
require 'skiplock/manager'
require 'skiplock/patch'
require 'skiplock/worker'
require 'skiplock/version'

module Skiplock
  DEFAULT_CONFIG = { 'graceful_shutdown' => 15, 'min_threads' => 1, 'max_threads' => 10, 'max_retries' => 20, 'log_file' => 'skiplock.log', 'log_level' => 'info', 'log_count' => 5, 'log_size' => 10485760, 'namespace' => nil, 'notification' => 'custom', 'extensions' => false, 'purge_completion' => true, 'queues' => { 'default' => 100, 'mailers' => 999 }, 'workers' => 0, 'stale_worker' => nil, 'enqueue_after_commit' => false }.freeze

  def self.logger=(l)
    @logger = l
  end

  def self.logger
    @logger
  end

  def self.namespace=(n)
    @namespace = n
  end

  def self.namespace
    @namespace || ''
  end

  def self.on_error(&block)
    @on_errors ||= []
    @on_errors << block
    block
  end

  def self.on_errors
    @on_errors || []
  end

  def self.table_name_prefix
    'skiplock.'
  end

  # Rails 7.2 asks the adapter whether a job enqueued inside a transaction
  # waits for its commit (config/skiplock.yml: enqueue_after_commit). By
  # default it doesn't: the job row is written in the same transaction as the
  # data, so both commit or neither does. (Rails 8 decides per job class:
  # ActiveJob::Base.enqueue_after_transaction_commit.)
  def self.enqueue_after_commit=(value)
    @enqueue_after_commit = value
  end

  def self.enqueue_after_commit
    @enqueue_after_commit == true
  end

  # Empties the queue of a database that was copied (e.g. to make another node
  # of a replicated cluster) and must not run the source's jobs: its jobs and
  # workers go (TRUNCATE: no row triggers, so no counters or notifications
  # from it); cron jobs are made again by the next master to start
  # (Cron.setup). The counters (the source's statistics) are kept unless
  # counters: true. Safe while skiplock runs: a worker whose row went
  # registers again at its next heartbeat.
  def self.reset!(counters: false)
    tables = [ Job.table_name, Worker.table_name ]
    tables << Counter.table_name if counters
    Job.connection.execute("TRUNCATE #{tables.join(', ')}")
    true
  end
end