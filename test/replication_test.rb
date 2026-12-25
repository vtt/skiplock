require_relative 'database_helper'
require 'active_job'

# What a copied database (a replicated cluster's new node, a restore) and a
# database on another server need from skiplock: workers that are gone
# cleaned up whatever their host, a worker whose row went registering again,
# the queue emptied on request, the queue's own connection, bulk enqueue.
class ReplicationTest < SkiplockTest
  class BulkJob < ActiveJob::Base
    def perform(*); end
  end

  def setup
    Skiplock.logger = Logger.new(nil)
    Skiplock.namespace = nil
    conn.execute('DELETE FROM skiplock.jobs; DELETE FROM skiplock.workers; DELETE FROM skiplock.counters')
  end

  def conn = Skiplock::Record.connection

  def worker(hostname:, age: 0, pid: Process.pid, master: false)
    w = Skiplock::Worker.create!(id: SecureRandom.uuid, pid: pid, sid: Process.getsid, capacity: 1, hostname: hostname, master: master)
    conn.execute("UPDATE skiplock.workers SET updated_at = (NOW() AT TIME ZONE 'UTC') - make_interval(secs => #{age}) WHERE id = '#{w.id}'")
    w
  end

  def job(worker: nil, running: false, **fields)
    Skiplock::Job.create!(id: SecureRandom.uuid, job_class: 'SomeJob', running: running, worker_id: worker&.id, data: {}, **fields)
  end

  def test_workers_gone_are_cleaned_up_on_this_host_and_with_stale_on_any_host_their_jobs_back_in_the_queue
    copied = worker(hostname: 'other-node', age: 3_600)       # (copied with the database: its heartbeat old)
    alive = worker(hostname: 'other-node', age: 30)           # (another host, beating)
    dead = worker(hostname: 'this-host', pid: 2**22 + 7)      # (this host: its process gone)
    mine = worker(hostname: 'this-host')
    silent = worker(hostname: 'this-host', age: 700)          # (this host: no heartbeat for over 10 minutes)
    stuck = job(worker: copied, running: true)
    running = job(worker: alive, running: true)

    Skiplock::Worker.cleanup('this-host')
    assert Skiplock::Worker.exists?(copied.id), 'host-affine by default: another host\'s worker waits for that host'
    refute Skiplock::Worker.exists?(dead.id), 'this host\'s: its process gone'
    refute Skiplock::Worker.exists?(silent.id), 'this host\'s: no heartbeat for 10 minutes'

    Skiplock::Worker.cleanup('this-host', stale: 600)
    Dir.chdir(Dir.mktmpdir) { Skiplock::Job.flush }

    assert_equal [ alive.id, mine.id ].sort, Skiplock::Worker.pluck(:id).sort
    refute stuck.reload.running, "the copied worker's job back in the queue"
    assert_nil stuck.worker_id
    assert running.reload.running, "a live worker's job untouched"
  end

  def test_a_worker_whose_row_went_registers_again_and_a_master_only_if_the_place_is_free
    pg = PG.connect(conn.raw_connection.conninfo_hash.compact)
    w = worker(hostname: 'this-host', master: true)
    w.instance_variable_set(:@connection, pg)
    drop = -> { conn.execute("DELETE FROM skiplock.workers WHERE id = '#{w.id}'") } # (removed by another host, as stale)
    drop.()
    w.send(:heartbeat)
    assert Skiplock::Worker.find(w.id).master, 'registered again, as master'

    drop.()
    other = worker(hostname: 'this-host', master: true) # (another took the master's place meanwhile)
    w.send(:heartbeat)
    refute Skiplock::Worker.find(w.id).master
    refute w.master
    assert Skiplock::Worker.find(other.id).master

    before = Skiplock::Worker.find(w.id).updated_at
    sleep 0.01
    w.send(:heartbeat)
    assert_operator Skiplock::Worker.find(w.id).updated_at, :>, before
  ensure
    pg&.close
  end

  # Puma's hot restart execs in the same process: no at_exit, so the master's
  # row stays, fresh, with this process's pid and sid; the restarted process
  # is the master again (it used to register as a plain worker, and every
  # other restart left the host without one: no CRON setup)
  def test_a_process_restarted_in_place_is_the_master_again_and_sets_up_cron
    before = worker(hostname: 'this-host', master: true) # (as the process left it before the exec)
    other = worker(hostname: 'other-node', master: true, pid: Process.pid) # (another host's: the same pid, not this process)
    manager = Skiplock::Manager.allocate
    manager.instance_variable_set(:@config, Skiplock::DEFAULT_CONFIG.dup.symbolize_keys)
    manager.instance_variable_set(:@hostname, 'this-host')
    manager.instance_variable_set(:@logger, Logger.new(nil))
    %i[setup_logger configure].each { |method| manager.define_singleton_method(method) {} }
    cron_setups = 0
    Skiplock::Worker.alias_method(:original_start, :start)
    Skiplock::Worker.remove_method(:start)
    Skiplock::Worker.define_method(:start) { |**| } # (no threads here)
    Skiplock::Cron.stub(:setup, -> { cron_setups += 1 }) { manager.async }
    current = manager.instance_variable_get(:@worker)
    assert current.master, 'the master again'
    assert_equal 1, cron_setups
    refute Skiplock::Worker.exists?(before.id), "the row from before the restart: gone"
    assert Skiplock::Worker.exists?(other.id), "another host's: kept"
    assert_equal [ current.id ], Skiplock::Worker.where(hostname: 'this-host').pluck(:id)
  ensure
    Skiplock::Worker.remove_method(:start)
    Skiplock::Worker.alias_method(:start, :original_start)
    Skiplock::Worker.remove_method(:original_start)
    manager&.instance_variable_set(:@shutdown_complete, true) # (its at_exit: nothing left to do)
  end

  # A host whose master is gone (nobody cleans up its row: only a master
  # does): a worker beside it takes over at its heartbeat and sets up the
  # CRON jobs; a live master stays
  def test_a_worker_takes_over_a_dead_master_never_a_live_one
    pg = PG.connect(conn.raw_connection.conninfo_hash.compact)
    posted = []
    executor = Object.new
    executor.define_singleton_method(:post) { |&block| posted << block }
    live = worker(hostname: 'this-host', master: true, age: 30)
    w = worker(hostname: 'this-host', pid: Process.pid)
    w.instance_variable_set(:@connection, pg)
    w.instance_variable_set(:@executor, executor)
    w.instance_variable_set(:@namespace_query, "namespace = ''")
    w.send(:take_over_master)
    refute w.master
    assert Skiplock::Worker.find(live.id).master, 'a live master stays'
    assert_empty posted

    conn.execute("UPDATE skiplock.workers SET updated_at = (NOW() AT TIME ZONE 'UTC') - make_interval(secs => 700) WHERE id = '#{live.id}'") # (no heartbeat for over 10 minutes)
    w.send(:take_over_master)
    assert w.master
    assert Skiplock::Worker.find(w.id).master, 'took over'
    refute Skiplock::Worker.exists?(live.id), "the dead master's row: gone"
    assert_equal 1, posted.size, 'the CRON jobs set up (and the queue flushed)'

    gone = worker(hostname: 'this-host', master: false, pid: 2**22 + 9) # (a process no longer running)
    conn.execute("UPDATE skiplock.workers SET master = FALSE WHERE id = '#{w.id}'; UPDATE skiplock.workers SET master = TRUE WHERE id = '#{gone.id}'")
    w.master = false
    w.send(:take_over_master)
    assert w.master, "a master whose process is gone: taken over at once"
  ensure
    pg&.close
  end

  def test_reset_empties_the_queue_and_forgets_the_workers_keeping_the_counters_unless_asked
    w = worker(hostname: 'other-node')
    job(worker: w, running: true)
    job(cron: '0 * * * *')
    conn.execute("INSERT INTO skiplock.counters (day, completions) VALUES (CURRENT_DATE, 5)")

    Skiplock.reset!
    assert_equal [ 0, 0, 1 ], [ Skiplock::Job.count, Skiplock::Worker.count, Skiplock::Counter.count ]

    Skiplock.reset!(counters: true)
    assert_equal 0, Skiplock::Counter.count
  end

  def test_enqueue_all_writes_every_job_in_one_insert_and_marks_them_enqueued
    at = Time.utc(2030, 1, 2, 3, 4, 5)
    jobs = [ BulkJob.new(1), BulkJob.new(2), BulkJob.new(3).tap { |j| j.scheduled_at = at } ]
    inserts = 0
    counter = ->(*, payload) { inserts += 1 if payload[:sql] =~ /\AINSERT INTO "skiplock"\."jobs"/ }
    ActiveSupport::Notifications.subscribed(counter, 'sql.active_record') do
      assert_equal 3, Skiplock::Job.enqueue_all(jobs)
    end

    assert_equal 1, inserts
    assert jobs.all?(&:successfully_enqueued?) if jobs.first.respond_to?(:successfully_enqueued?)
    rows = Skiplock::Job.where(id: jobs.map(&:job_id)).index_by(&:id)
    assert_equal [ [ 1 ], [ 2 ], [ 3 ] ], jobs.map { |j| rows[j.job_id].data['arguments'] }
    assert_equal 'ReplicationTest::BulkJob', rows[jobs.first.job_id].job_class
    assert_nil rows[jobs.first.job_id].scheduled_at
    assert_equal at.to_i, rows[jobs.last.job_id].scheduled_at.to_i
  end

  def test_the_queue_has_a_base_class_of_its_own_using_the_app_connection_until_configured
    assert Skiplock::Record.abstract_class?
    [ Skiplock::Job, Skiplock::Worker, Skiplock::Counter ].each { |model| assert_operator model, :<, Skiplock::Record }
    assert_same ActiveRecord::Base.connection_pool, Skiplock::Job.connection_pool
  end

  def test_after_commit_is_off_by_default_for_rails_7_2_and_follows_the_setting
    adapter = ActiveJob::QueueAdapters::SkiplockAdapter.allocate
    refute adapter.enqueue_after_transaction_commit?
    Skiplock.enqueue_after_commit = true
    assert adapter.enqueue_after_transaction_commit?
  ensure
    Skiplock.enqueue_after_commit = false
  end
end
