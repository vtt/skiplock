require_relative 'database_helper'
require 'active_job'
require 'concurrent'

# Rails' reloader and executor, as the worker's loop uses them (no app here)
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

# The dispatcher decides when a job is due by the database's clock, not the
# server's it runs on (the database may run on another server): with this
# server's clock an hour off either way, a job due now runs now, and one due
# in two seconds runs in two seconds.
class DispatchClockTest < SkiplockTest
  RUNS = Queue.new

  class ClockJob < ActiveJob::Base
    def perform(name) = RUNS << [ name, Process.clock_gettime(Process::CLOCK_MONOTONIC) ]
  end

  def setup
    ActiveJob::Base.logger = Logger.new(nil)
    Skiplock.logger = Logger.new(nil)
    Skiplock.namespace = nil
    Skiplock::Record.connection.execute('DELETE FROM skiplock.jobs; DELETE FROM skiplock.workers')
    RUNS.clear
  end

  # a job due at the database's now + seconds
  def enqueue(name, seconds)
    job = ClockJob.new(name)
    Skiplock::Job.create!(Skiplock::Job.row_of(job, nil))
    Skiplock::Record.connection.execute("UPDATE skiplock.jobs SET scheduled_at = (NOW() AT TIME ZONE 'UTC') + make_interval(secs => #{seconds}) WHERE id = '#{job.job_id}'")
  end

  def run_with_clock_off_by(offset)
    real = Time.method(:now)
    worker = Skiplock::Worker.generate(capacity: 2, hostname: 'clock-test')
    Time.stub(:now, -> { real.call + offset }) do
      worker.start(**Skiplock::DEFAULT_CONFIG.transform_keys(&:to_sym).merge(min_threads: 1, max_threads: 2, purge_completion: true))
      yield
    end
  ensure
    worker&.shutdown
  end

  def next_run(timeout)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    loop do
      return RUNS.pop(true) rescue nil
      return nil if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.05
    end
  end

  def test_this_server_an_hour_behind_a_job_due_now_runs_now
    run_with_clock_off_by(-3600) do
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      enqueue('now', 0)
      name, at = next_run(10)
      assert_equal 'now', name, 'run (it waited an hour by this server\'s clock before)'
      assert_operator at - started, :<, 6
    end
  end

  def test_this_server_an_hour_ahead_a_job_due_in_two_seconds_waits_for_them
    run_with_clock_off_by(3600) do
      sleep 3.5 # (the worker's loop starts after 3 s)
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      enqueue('later', 2)
      name, at = next_run(10)
      assert_equal 'later', name
      assert_operator at - started, :>=, 1.5, 'not at once (by this server\'s clock it was due an hour ago)'
    end
  end
end
