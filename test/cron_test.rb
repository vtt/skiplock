require_relative 'test_helper'
require 'stringio'

# Cron.setup's failures are logged, never hidden: the CRON jobs wait for the
# next start meanwhile, and the log says why.
class CronTest < SkiplockTest
  def with_log
    io = StringIO.new
    previous = Skiplock.logger
    Skiplock.logger = Logger.new(io)
    yield
    io.string
  ensure
    Skiplock.logger = previous
  end

  def test_a_failing_setup_is_logged
    rails = Module.new
    rails.define_singleton_method(:application) { raise IOError, 'database not ready' }
    log = with_log do
      Object.stub_const_rails(rails) { Skiplock::Cron.setup }
    end
    assert_match(/CRON jobs not scheduled: IOError: database not ready/, log)
  end

  def test_a_master_already_running_is_said_and_another_error_logged
    calls = 0
    create = lambda do |**attrs|
      calls += 1
      raise(calls == 1 ? ActiveRecord::RecordNotUnique.new('dup') : ActiveRecord::ConnectionNotEstablished.new('down')) if attrs[:master]
      attrs
    end
    log = with_log do
      Skiplock::Worker.stub(:create!, create) do
        assert_equal false, Skiplock::Worker.generate(capacity: 1, hostname: 'h')[:master]
        assert_equal false, Skiplock::Worker.generate(capacity: 1, hostname: 'h')[:master]
      end
    end
    assert_match(/Another master worker runs on h/, log)
    assert_match(/Unable to register as the master worker \(ActiveRecord::ConnectionNotEstablished: down\)/, log)
  end
end

class Object
  # a Rails of the test's own for the block (none is loaded here)
  def self.stub_const_rails(rails)
    had = Object.const_defined?(:Rails, false)
    old = Object.send(:remove_const, :Rails) if had
    Object.const_set(:Rails, rails)
    yield
  ensure
    Object.send(:remove_const, :Rails)
    Object.const_set(:Rails, old) if had
  end
end
