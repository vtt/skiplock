require_relative 'database_helper'

class JobTest < SkiplockTest
  def test_retry_delay_adds_five_seconds_to_exponential_backoff
    [
      [1, 7],
      [2, 9],
      [10, 1_029],
      [20, 1_048_581]
    ].each do |executions, expected_delay|
      job = Skiplock::Job.create!(
        id: SecureRandom.uuid,
        job_class: 'RetryingJob',
        executions: executions,
        exception_executions: {},
        data: {},
        running: true
      )
      job.exception = RuntimeError.new('retry me')
      job.max_retries = 20
      now = Time.utc(2026, 1, 1)

      Skiplock::Job.stub(:db_now, now) { job.dispose } # (the database's clock: the dispatcher compares with it)

      assert_in_delta now.to_f + expected_delay,
                      job.reload.scheduled_at.to_f,
                      0.001,
                      "unexpected delay for execution #{executions}"
      refute job.running
      assert_nil job.expired_at
    end
  end
end
