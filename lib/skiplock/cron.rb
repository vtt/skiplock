require 'cron_parser'
module Skiplock
  class Cron
    def self.setup
      cronjobs = []
      Rails.application.eager_load!
      ActiveJob::Base.descendants.each do |j|
        next unless j.const_defined?('CRON')
        cron = j.const_get('CRON')
        job = Job.find_by('job_class = ? AND cron IS NOT NULL', j.name) || Job.new(job_class: j.name, queue_name: j.queue_as, cron: cron, locale: I18n.locale, timezone: Time.zone.name)
        time = self.next_schedule_at(cron)
        if time
          job.cron = cron
          job.running = false
          job.scheduled_at = Time.at(time) unless job.try(:executions).to_i > 0  # do not update schedule of retrying cron jobs
          if job.save
            cronjobs << j.name
          else
            Skiplock.logger&.error("[Skiplock] CRON job #{j.name} not scheduled: #{job.errors.full_messages.join(', ')}")
          end
        else
          Skiplock.logger&.error("[Skiplock] CRON job #{j.name} not scheduled: invalid CRON '#{cron}'")
        end
      end
      query = Job.where('cron IS NOT NULL')
      query = query.where('job_class NOT IN (?)', cronjobs) if cronjobs.count > 0
      query.delete_all
    rescue StandardError => ex # (the jobs still run; the CRON ones wait for the next start: said, never hidden)
      Skiplock.logger&.error("[Skiplock] CRON jobs not scheduled: #{ex.class}: #{ex.message}")
      Skiplock.logger&.error(ex.backtrace.first(10).join("\n")) if ex.backtrace
    end

    def self.next_schedule_at(cron)
      time = CronParser.new(cron).next
      time = time + (time <= Time.now ? 60 : Time.now.sec)
      time.to_f  
    rescue
    end
  end
end