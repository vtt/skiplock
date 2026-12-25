module Skiplock
  class Worker < Record
    self.implicit_order_column = 'updated_at'
    has_many :jobs, inverse_of: :worker

    # Workers that are gone, their running jobs back in the queue at the
    # next Job.flush. This host's: a process no longer running, or no
    # heartbeat (every minute) for 10 minutes. Other hosts' only with
    # `stale` (config stale_worker, seconds): no heartbeat for that long (the
    # process gone, the host down or cut off that long, or rows copied with
    # the database from another server). Without it ownership stays
    # host-affine: a host's jobs wait for that host (see Fault tolerant in
    # the README). (A host cut off longer than `stale` that comes back: its
    # jobs may have run again elsewhere; its workers register again.)
    OWN_HOST_STALE = 600

    def self.cleanup(hostname = nil, stale: nil)
      scope = self.where(namespace: Skiplock.namespace)
      older = ->(seconds) { scope.where("updated_at < (NOW() AT TIME ZONE 'UTC') - make_interval(secs => ?)", seconds.to_f) }
      own = scope.where(hostname: hostname || Socket.gethostname)
      delete_ids = (stale ? older.(stale) : older.(OWN_HOST_STALE).merge(own)).pluck(:id)
      own.where.not(id: delete_ids).each do |worker|
        sid = Process.getsid(worker.pid) rescue nil
        delete_ids << worker.id if worker.sid != sid
      end
      self.where(id: delete_ids).delete_all if delete_ids.count > 0
    end

    # The host's master when there's none (it schedules the CRON jobs), else
    # a worker beside it: the reason said when it isn't the master. A row of
    # this very process is from before it restarted in place (Puma's hot
    # restart execs in the same process: no at_exit, its row left, fresh, its
    # pid and sid this process's, so cleanup keeps it): gone first, or it
    # would hold the master's place until it's 10 minutes old.
    def self.generate(capacity:, hostname:, master: true)
      previous = self.where(namespace: Skiplock.namespace, hostname: hostname, pid: Process.pid).delete_all
      Skiplock.logger&.info("[Skiplock] Removed #{previous} worker row#{'s' if previous > 1} of this process (PID: #{Process.pid}) from before it restarted in place") if previous > 0
      worker = self.create!(pid: Process.pid, sid: Process.getsid(), master: master, hostname: hostname, capacity: capacity, namespace: Skiplock.namespace)
    rescue StandardError => ex
      if ex.is_a?(ActiveRecord::RecordNotUnique)
        Skiplock.logger&.info("[Skiplock] Another master worker runs on #{hostname}: this one (PID: #{Process.pid}) isn't the master (it doesn't schedule CRON jobs)")
      else
        Skiplock.logger&.error("[Skiplock] Unable to register as the master worker (#{ex.class}: #{ex.message}): registering as a worker")
      end
      worker = self.create!(pid: Process.pid, sid: Process.getsid(), master: false, hostname: hostname, capacity: capacity, namespace: Skiplock.namespace)
    end

    def shutdown
      @shutdown_mutex ||= Mutex.new
      @shutdown_mutex.synchronize do
        return if @shutdown_complete
        @running = false
        @dispatch_mutex ||= Mutex.new
        if @executor
          @dispatch_mutex.synchronize { @executor.shutdown }
          @executor.kill unless @executor.wait_for_termination((@config || {})[:graceful_shutdown])
        end
        @shutdown_complete = true
        begin
          self.delete
        rescue StandardError => ex
          Skiplock.logger.error("[Skiplock] Unable to delete worker #{self.id} during shutdown: #{ex}") if Skiplock.logger
        end
        worker_num = @num.to_i
        worker_count = (@config || {})[:workers].to_i
        Skiplock.logger.info "[Skiplock] Shutdown of #{self.master ? 'master' : 'cluster'} worker#{(' ' + worker_num.to_s) if worker_num > 0 && worker_count > 2} (PID: #{self.pid}) was completed." if Skiplock.logger
      end
    end

    def start(worker_num: 0, **config)
      @num = worker_num
      @config = config
      @pg_config = Record.connection.raw_connection.conninfo_hash.compact
      @namespace_query = Skiplock.namespace.nil? ? "namespace IS NULL" : "namespace = '#{Skiplock.namespace}'"
      @queues_order_query = @config[:queues].map { |q,v| "WHEN queue_name = '#{q}' THEN #{v}" }.join(' ') if @config[:queues].is_a?(Hash) && @config[:queues].count > 0
      @running = true
      @dispatch_mutex = Mutex.new
      @map = ::PG::TypeMapByOid.new
      @map.add_coder(::PG::TextDecoder::Boolean.new(oid: 16, name: 'bool'))
      @map.add_coder(::PG::TextDecoder::Integer.new(oid: 20, name: 'int8'))
      @map.add_coder(::PG::TextDecoder::Integer.new(oid: 21, name: 'int2'))
      @map.add_coder(::PG::TextDecoder::Integer.new(oid: 23, name: 'int4'))
      @map.add_coder(::PG::TextDecoder::TimestampUtc.new(oid: 1114, name: 'timestamp'))
      @map.add_coder(::PG::TextDecoder::String.new(oid: 2950, name: 'uuid'))
      @map.add_coder(::PG::TextDecoder::JSON.new(oid: 3802, name: 'jsonb'))
      @executor = Concurrent::ThreadPoolExecutor.new(min_threads: @config[:min_threads] + 1, max_threads: @config[:max_threads] + 1, max_queue: @config[:max_threads] + 1, idletime: 60, auto_terminate: false, fallback_policy: :abort)
      @executor.post { run }
      if @config[:standalone]
        Process.setproctitle("skiplock: #{self.master ? 'master' : 'cluster'} worker#{(' ' + @num.to_s) if @num > 0 && @config[:workers] > 2} [#{Rails.application.class.name.deconstantize.downcase}:#{Rails.env}]")
        Record.connection.throw_away!
      end
    end

    private

    def establish_connection
      @connection = ::PG.connect(@pg_config)
      @connection.type_map_for_results = @map
      @connection.exec("SET TIME ZONE 'UTC'").clear # (as Rails' own sessions: the times it writes are UTC like theirs)
      @db_offset = @connection.exec('SELECT EXTRACT(EPOCH FROM NOW())::float8 AS now').first['now'].to_f - Time.now.to_f
      @connection.exec('LISTEN "skiplock::jobs"').clear
      @connection.exec('LISTEN "skiplock::workers"').clear
    end

    def run
      sleep 3
      Skiplock.logger.info "[Skiplock] Starting in #{@config[:standalone] ? 'standalone' : 'async'} mode (PID: #{self.pid}) with #{@config[:max_threads]} max threads as #{self.master ? 'master' : 'cluster'} worker#{(' ' + @num.to_s) if @num > 0 && @config[:workers] > 2}..."
      next_schedule_at = Time.now.to_f
      pg_exception_timestamp = nil
      timestamp = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      while @running
        Rails.application.reloader.wrap do
          begin
            if @connection.nil? || @connection.status != ::PG::CONNECTION_OK
              establish_connection
              @executor.post { Rails.application.executor.wrap { Job.flush } } if self.master
              pg_exception_timestamp = nil
              next_schedule_at = Time.now.to_f
            end
            if Time.now.to_f >= next_schedule_at && @executor.remaining_capacity > 1  # reserves 1 slot in queue for Job.flush in case of pg_connection error
              @dispatch_mutex.synchronize do
                if @running
                  result = nil
                  @connection.transaction do |conn|
                    # due by the database's clock (not this server's: the database may run on another);
                    # its clock's offset from this one kept, to wait for a job scheduled later
                    conn.exec("SELECT id, running, scheduled_at, (scheduled_at IS NULL OR scheduled_at <= (NOW() AT TIME ZONE 'UTC')) AS due, EXTRACT(EPOCH FROM NOW())::float8 AS db_now FROM skiplock.jobs WHERE running = FALSE AND expired_at IS NULL AND finished_at IS NULL AND #{@namespace_query} ORDER BY scheduled_at ASC NULLS FIRST,#{@queues_order_query ? ' CASE ' + @queues_order_query + ' ELSE NULL END ASC NULLS LAST,' : ''} priority ASC NULLS LAST, created_at ASC FOR UPDATE SKIP LOCKED LIMIT 1") do |r|
                      result = r.first
                      @db_offset = result['db_now'].to_f - Time.now.to_f if result
                      conn.exec("UPDATE skiplock.jobs SET running = TRUE, worker_id = '#{self.id}', updated_at = (NOW() AT TIME ZONE 'UTC') WHERE id = '#{result['id']}' RETURNING *") { |r| result = r.first } if result && result['due']
                    end
                  end
                  if result && result['running']
                    @executor.post { Rails.application.executor.wrap { Job.instantiate(result).execute(purge_completion: @config[:purge_completion], max_retries: @config[:max_retries]) } }
                  else
                    next_schedule_at = (result ? local_time(result['scheduled_at'].to_f) : Float::INFINITY)
                  end
                end
              end
            end
            notifications = { 'skiplock::jobs' => [], 'skiplock::workers' => [] }
            @connection.wait_for_notify(0.2) do |channel, pid, payload|
              notifications[channel] << payload if payload
              loop do
                payload = @connection.notifies
                break unless @running && payload
                notifications[payload[:relname]] << payload[:extra]
              end
              notifications['skiplock::jobs'].each do |n|
                op, id, worker_id, namespace, job_class, queue_name, running, expired_at, finished_at, scheduled_at = n.split(',')
                next if op == 'DELETE' || running == 'true' || namespace != Skiplock.namespace || expired_at.to_f > 0 || finished_at.to_f > 0
                next_schedule_at = local_time(scheduled_at.to_f) if local_time(scheduled_at.to_f) < next_schedule_at
              end
            end
            if Process.clock_gettime(Process::CLOCK_MONOTONIC) - timestamp > 60
              heartbeat
              take_over_master unless self.master
              @executor.post { Rails.application.executor.wrap { Worker.cleanup(self.hostname, stale: @config[:stale_worker]); Job.flush } } if self.master
              timestamp = Process.clock_gettime(Process::CLOCK_MONOTONIC)
            end
          rescue Exception => ex
            report_exception = true
            # if error is with database connection then only report if it persists longer than 1 minute
            if @connection.nil? || @connection.status != ::PG::CONNECTION_OK
              report_exception = false if pg_exception_timestamp.nil? || Process.clock_gettime(Process::CLOCK_MONOTONIC) - pg_exception_timestamp <= 60
              pg_exception_timestamp ||= Process.clock_gettime(Process::CLOCK_MONOTONIC)
            end
            if report_exception
              Skiplock.logger.error(ex.to_s)
              Skiplock.logger.error(ex.backtrace.join("\n"))
              Skiplock.on_errors.each { |p| p.call(ex) }
            end
            wait(5)
          end
          sleep(0.3)
        end
      end
    ensure
      @connection.close if @connection && !@connection.finished?
    end

    # this worker alive (updated_at); its row gone (removed as stale by
    # another host while this one was cut off, or the queue reset): made
    # again, the same id (a master again only if no other master took the
    # place meanwhile)
    def heartbeat
      return if @connection.exec("UPDATE skiplock.workers SET updated_at = (NOW() AT TIME ZONE 'UTC') WHERE id = '#{self.id}'").cmd_tuples > 0
      columns = 'id, pid, sid, capacity, hostname, namespace, master'
      values = [ self.id, self.pid, self.sid, self.capacity, self.hostname, self.namespace.to_s ]
      placeholders = '$1, $2, $3, $4, $5, $6'
      registered = self.master && @connection.exec_params("INSERT INTO skiplock.workers (#{columns}) VALUES (#{placeholders}, TRUE) ON CONFLICT DO NOTHING", values).cmd_tuples > 0
      unless registered
        @connection.exec_params("INSERT INTO skiplock.workers (#{columns}) VALUES (#{placeholders}, FALSE) ON CONFLICT (id) DO NOTHING", values).clear
        self.master = false
      end
      Skiplock.logger.warn "[Skiplock] Worker #{self.id} (PID: #{self.pid}) was not registered (removed as stale, or the queue reset): registered again#{' as master' if registered}" if Skiplock.logger
    end

    # This host without a live master (its process gone, or no heartbeat for
    # OWN_HOST_STALE: only the master cleans up, so nobody else would): this
    # worker becomes it, the dead one's row gone, and sets up the CRON jobs;
    # another worker that got there first keeps it
    def take_over_master
      masters = @connection.exec_params("SELECT id, pid, sid, EXTRACT(EPOCH FROM ((NOW() AT TIME ZONE 'UTC') - updated_at))::float8 AS idle FROM skiplock.workers WHERE hostname = $1 AND #{@namespace_query} AND master = TRUE AND id <> $2", [ self.hostname, self.id ]).to_a
      return if masters.any? { |row| row['idle'].to_f < OWN_HOST_STALE && (Process.getsid(row['pid'].to_i) rescue nil) == row['sid'].to_i }
      @connection.transaction do |conn|
        masters.each { |row| conn.exec_params('DELETE FROM skiplock.workers WHERE id = $1', [ row['id'] ]).clear }
        conn.exec_params('UPDATE skiplock.workers SET master = TRUE WHERE id = $1', [ self.id ]).clear
      end
      self.master = true
      Skiplock.logger&.info("[Skiplock] No live master worker on #{self.hostname}: this one (PID: #{self.pid}) took over (it schedules the CRON jobs)")
      @executor.post { Rails.application.executor.wrap { Cron.setup; Job.flush } }
    rescue ::PG::UniqueViolation
      # (another worker of this host became it first)
    end

    # a time on the database's clock, on this server's (see run)
    def local_time(db_time)
      db_time - (@db_offset || 0)
    end

    def wait(timeout = 1)
      t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      while @running
        sleep(0.5)
        break if Process.clock_gettime(Process::CLOCK_MONOTONIC) - t > timeout
      end
    end
  end
end
