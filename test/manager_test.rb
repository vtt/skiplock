require_relative 'test_helper'

class ManagerTest < SkiplockTest
  FakeWorker = Struct.new(:master, :manager, :shutdown_count) do
    def start(**)
      manager.instance_variable_set(:@shutdown, true)
    end

    def shutdown
      self.shutdown_count = shutdown_count.to_i + 1
      true
    end
  end

  def test_standalone_master_sets_up_cron
    manager = Skiplock::Manager.allocate
    manager.instance_variable_set(:@config, Skiplock::DEFAULT_CONFIG.dup.symbolize_keys)
    manager.instance_variable_set(:@hostname, 'test-host')
    manager.instance_variable_set(:@logger, Logger.new(nil))
    %i[setup_logger configure banner].each do |method|
      manager.define_singleton_method(method) {}
    end
    worker = FakeWorker.new(true, manager, 0)
    cron_setup_calls = 0

    Signal.stub(:trap, nil) do
      Skiplock::Worker.stub(:cleanup, nil) do
        Skiplock::Worker.stub(:generate, worker) do
          Skiplock::Cron.stub(:setup, -> { cron_setup_calls += 1 }) do
            manager.standalone(workers: 1)
          end
        end
      end
    end

    assert_equal 1, cron_setup_calls
  end

  def test_async_shutdown_is_idempotent_for_puma_exit_callbacks
    manager = Skiplock::Manager.allocate
    worker = FakeWorker.new(true, manager, 0)
    manager.instance_variable_set(:@worker, worker)
    manager.instance_variable_set(:@worker_pid, Process.pid)

    manager.shutdown
    manager.shutdown

    assert_equal 1, worker.shutdown_count
  end

  def test_preloaded_puma_child_does_not_shutdown_parent_worker
    manager = Skiplock::Manager.allocate
    worker = FakeWorker.new(true, manager, 0)
    manager.instance_variable_set(:@worker, worker)
    manager.instance_variable_set(:@worker_pid, Process.pid + 1)

    manager.shutdown

    assert_equal 0, worker.shutdown_count
  end

  def test_reap_children_kills_a_child_that_ignores_term_at_deadline
    skip 'fork is not supported on this platform' unless Process.respond_to?(:fork)

    reader, writer = IO.pipe
    pid = fork do
      reader.close
      Signal.trap('TERM') {}
      writer.write('ready')
      writer.close
      sleep
    end
    writer.close
    reader.read(5)
    reader.close

    manager = Skiplock::Manager.allocate
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 0.2
    manager.send(:signal_children, [pid], 'TERM')
    manager.send(:reap_children, [pid], deadline)

    assert_raises(Errno::ECHILD) { Process.waitpid(pid, Process::WNOHANG) }
  ensure
    if pid
      begin
        Process.kill('KILL', pid)
      rescue Errno::ESRCH
      end
      wait_for_child(pid)
    end
  end
end
