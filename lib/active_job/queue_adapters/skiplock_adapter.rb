module ActiveJob
  module QueueAdapters
    class SkiplockAdapter
      def initialize
        Rails.application.config.after_initialize { Rails.application.config.skiplock = Skiplock::Manager.new }
      end

      def enqueue(job)
        Skiplock::Job.enqueue(job)
      end

      def enqueue_at(job, timestamp)
        Skiplock::Job.enqueue_at(job, timestamp)
      end

      # perform_all_later: every job in one INSERT
      def enqueue_all(jobs)
        Skiplock::Job.enqueue_all(jobs)
      end

      # (asked by Rails 7.2 only: Skiplock.enqueue_after_commit)
      def enqueue_after_transaction_commit?
        Skiplock.enqueue_after_commit
      end
    end
  end
end
