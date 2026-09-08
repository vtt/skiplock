require_relative 'test_helper'

class WorkerTest < SkiplockTest
  FakeExecutor = Struct.new(:shutdown_count, :kill_count, :terminated) do
    def shutdown
      self.shutdown_count = shutdown_count.to_i + 1
    end

    def wait_for_termination(_timeout)
      terminated
    end

    def kill
      self.kill_count = kill_count.to_i + 1
    end
  end

  def build_worker(executor, &delete_worker)
    worker = Skiplock::Worker.allocate
    worker.instance_variable_set(:@executor, executor)
    worker.instance_variable_set(:@config, { graceful_shutdown: 15, workers: 0 })
    worker.instance_variable_set(:@num, 0)
    worker.instance_variable_set(:@dispatch_mutex, Mutex.new)
    worker.define_singleton_method(:master) { true }
    worker.define_singleton_method(:pid) { Process.pid }
    worker.define_singleton_method(:id) { 'worker-id' }
    worker.define_singleton_method(:delete, &(delete_worker || -> { true }))
    worker
  end

  def test_shutdown_is_idempotent
    executor = FakeExecutor.new(0, 0, true)
    deletes = 0
    worker = build_worker(executor) { deletes += 1 }
    Skiplock.logger = Logger.new(nil)

    worker.shutdown
    worker.shutdown

    assert_equal 1, executor.shutdown_count
    assert_equal 0, executor.kill_count
    assert_equal 1, deletes
  end

  def test_shutdown_before_start_is_safe
    deletes = 0
    worker = Skiplock::Worker.allocate
    worker.define_singleton_method(:master) { true }
    worker.define_singleton_method(:pid) { Process.pid }
    worker.define_singleton_method(:id) { 'worker-id' }
    worker.define_singleton_method(:delete) { deletes += 1 }
    Skiplock.logger = Logger.new(nil)

    worker.shutdown
    worker.shutdown

    assert_equal 1, deletes
    assert worker.instance_variable_get(:@shutdown_complete)
  end

  def test_shutdown_kills_executor_after_grace_period
    executor = FakeExecutor.new(0, 0, false)
    worker = build_worker(executor)
    Skiplock.logger = Logger.new(nil)

    worker.shutdown

    assert_equal 1, executor.kill_count
  end

  def test_disconnected_database_does_not_break_puma_shutdown
    executor = FakeExecutor.new(0, 0, true)
    worker = build_worker(executor) { raise ActiveRecord::ConnectionNotEstablished }
    Skiplock.logger = Logger.new(nil)

    worker.shutdown

    assert_equal 1, executor.shutdown_count
  end

  def test_shutdown_waits_for_claim_and_submit_to_finish
    executor = FakeExecutor.new(0, 0, true)
    worker = build_worker(executor)
    Skiplock.logger = Logger.new(nil)
    dispatch_mutex = worker.instance_variable_get(:@dispatch_mutex)
    locked = Queue.new
    release = Queue.new
    dispatcher = Thread.new do
      dispatch_mutex.synchronize do
        locked << true
        release.pop
      end
    end
    locked.pop

    shutdown = Thread.new { worker.shutdown }
    Thread.pass until shutdown.stop?
    assert_equal 0, executor.shutdown_count

    release << true
    dispatcher.join
    shutdown.join
    assert_equal 1, executor.shutdown_count
  end
end
