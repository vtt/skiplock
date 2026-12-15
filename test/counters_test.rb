require_relative 'database_helper'
require 'active_job'
require 'concurrent'

unless defined?(Rails)
  module Rails
    class Wrapper
      def wrap = yield
    end

    class App
      def reloader = Wrapper.new
      def executor = Wrapper.new
    end

    def self.application = (@application ||= App.new)
  end
end

# The counters (skiplock.counters, kept by the jobs' trigger), as a real
# worker runs jobs: each run of a job counted once, under the right name.
class CountersTest < SkiplockTest
  class OkJob < ActiveJob::Base
    def perform = nil
  end

  class FailJob < ActiveJob::Base
    def perform = raise('no')
  end

  class RetryOnJob < ActiveJob::Base
    cattr_accessor :runs, default: 0
    retry_on RuntimeError, wait: 0, attempts: 2
    def perform = (self.class.runs += 1) && raise('again')
  end

  def setup
    ActiveJob::Base.logger = Logger.new(nil)
    ActiveJob::Base.queue_adapter = ActiveJob::QueueAdapters::SkiplockAdapter.allocate # (no Rails app: its manager not started)
    ActiveJob::Base.include(Skiplock::Patch) # (as the manager does: a retry_on's re-enqueue says so)
    Skiplock.logger = Logger.new(nil)
    Skiplock.namespace = nil
    Skiplock::Record.connection.execute('DELETE FROM skiplock.jobs; DELETE FROM skiplock.workers; DELETE FROM skiplock.counters')
    RetryOnJob.runs = 0
  end

  def counts
    row = Skiplock::Record.connection.select_one('SELECT sum(dispatches) d, sum(retries) r, sum(completions) c, sum(failures) f, sum(expiries) e, count(*) n FROM skiplock.counters')
    row.transform_values(&:to_i).transform_keys(&:to_sym)
  end

  def with_worker(**config)
    worker = Skiplock::Worker.generate(capacity: 2, hostname: 'counters-test')
    worker.start(**Skiplock::DEFAULT_CONFIG.transform_keys(&:to_sym).merge(min_threads: 1, max_threads: 2, purge_completion: true, max_retries: 20).merge(config))
    yield
  ensure
    worker&.shutdown
  end

  def wait_until(timeout = 15)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    sleep 0.1 until yield || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
  end

  def jobs = Skiplock::Job.count

  def test_a_job_run_and_purged_one_dispatch_one_completion
    with_worker do
      OkJob.perform_later
      wait_until { jobs.zero? }
    end
    assert_equal({ d: 1, r: 0, c: 1, f: 0, e: 0, n: 1 }, counts)
  end

  def test_a_job_run_and_kept_one_completion
    with_worker(purge_completion: false) do
      OkJob.perform_later
      wait_until { Skiplock::Job.where.not(finished_at: nil).exists? }
      sleep 0.3
    end
    assert_equal({ d: 1, r: 0, c: 1, f: 0, e: 0, n: 1 }, counts)
  end

  def test_perform_all_later_each_counted_as_it_runs_not_when_enqueued
    ActiveJob.perform_all_later(Array.new(3) { OkJob.new })
    assert_equal 0, counts[:n], 'enqueuing counts nothing'
    with_worker do
      wait_until { jobs.zero? }
    end
    assert_equal({ d: 3, r: 0, c: 3, f: 0, e: 0, n: 1 }, counts)
  end

  def test_a_failure_then_its_retry_then_expiry
    with_worker(max_retries: 1) do
      FailJob.perform_later
      wait_until { Skiplock::Job.where.not(scheduled_at: nil).exists? }
      assert_equal({ d: 1, r: 0, c: 0, f: 1, e: 0, n: 1 }, counts, 'failed once: retried later')
      Skiplock::Record.connection.execute('UPDATE skiplock.jobs SET scheduled_at = NULL') # (its retry due now)
      wait_until { Skiplock::Job.where.not(expired_at: nil).exists? }
      sleep 0.3
    end
    assert_equal({ d: 1, r: 1, c: 0, f: 1, e: 1, n: 1 }, counts, 'its retry counted as one, then out of retries: expired')
  end

  def test_active_jobs_own_retry_on_its_retry_counted_then_its_last_failure_an_expiry
    with_worker do
      RetryOnJob.perform_later # (attempts: 2)
      wait_until { Skiplock::Job.where.not(expired_at: nil).exists? }
      sleep 0.3
    end
    assert_equal 2, RetryOnJob.runs
    assert_equal({ d: 1, r: 1, c: 0, f: 1, e: 1, n: 1 }, counts)
  end

  def test_the_day_is_the_databases_utc_day_whichever_connection_counts
    with_worker do
      OkJob.perform_later
      wait_until { jobs.zero? }
    end
    days = Skiplock::Record.connection.select_values('SELECT day FROM skiplock.counters').map(&:to_s)
    assert_equal [ Skiplock::Record.connection.select_value("SELECT (now() AT TIME ZONE 'UTC')::date").to_s ], days
  end
end
