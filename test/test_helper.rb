require 'bundler/setup'
require 'logger'
require 'minitest/autorun'
require 'minitest/mock'
require 'skiplock'

class SkiplockTest < Minitest::Test
  def wait_for_child(pid)
    Process.waitpid(pid)
  rescue Errno::ECHILD
  end
end
