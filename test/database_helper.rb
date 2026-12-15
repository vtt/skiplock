require_relative 'test_helper'
require 'securerandom'

ActiveRecord::Base.establish_connection(
  ENV.fetch('DATABASE_URL', 'postgresql:///skiplock_test')
)

connection = ActiveRecord::Base.connection
connection.execute('DROP SCHEMA IF EXISTS skiplock CASCADE')
connection.execute('CREATE SCHEMA skiplock')
connection.execute(<<~SQL)
  CREATE TABLE skiplock.workers (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    pid integer NOT NULL,
    sid integer NOT NULL,
    capacity integer NOT NULL,
    hostname varchar NOT NULL,
    namespace varchar NOT NULL DEFAULT '',
    master boolean NOT NULL DEFAULT false,
    data jsonb,
    created_at timestamp NOT NULL DEFAULT NOW(),
    updated_at timestamp NOT NULL DEFAULT NOW()
  )
SQL
connection.execute(<<~SQL)
  CREATE TABLE skiplock.jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    worker_id uuid,
    job_class varchar NOT NULL,
    namespace varchar NOT NULL DEFAULT '',
    queue_name varchar,
    locale varchar,
    timezone varchar,
    cron varchar,
    priority integer,
    executions integer,
    exception_executions jsonb,
    data jsonb,
    running boolean NOT NULL DEFAULT false,
    expired_at timestamp,
    finished_at timestamp,
    scheduled_at timestamp,
    created_at timestamp NOT NULL DEFAULT NOW(),
    updated_at timestamp NOT NULL DEFAULT NOW()
  )
SQL
connection.execute(<<~SQL)
  CREATE TABLE skiplock.counters (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    completions integer NOT NULL DEFAULT 0,
    dispatches integer NOT NULL DEFAULT 0,
    expiries integer NOT NULL DEFAULT 0,
    failures integer NOT NULL DEFAULT 0,
    retries integer NOT NULL DEFAULT 0,
    namespace varchar NOT NULL DEFAULT '',
    day date NOT NULL
  )
SQL
connection.execute("CREATE UNIQUE INDEX workers_unique_master_index ON skiplock.workers(hostname,namespace) WHERE master = TRUE")

# the notifications and counters, as the migration makes them (lib/generators/skiplock/templates/migration.rb.erb)
connection.execute(<<~'SQL')
CREATE OR REPLACE FUNCTION skiplock.notify_jobs() RETURNS TRIGGER AS $$
  DECLARE
    record RECORD;
  BEGIN
    record = NEW;
    IF TG_OP = 'DELETE' THEN
      record = OLD;
      IF record.running IS TRUE THEN
        INSERT INTO skiplock.counters (namespace,day,completions) VALUES (record.namespace,NOW(),1) ON CONFLICT (namespace,day) DO UPDATE SET completions = skiplock.counters.completions + 1;
      END IF;
    ELSIF TG_OP = 'UPDATE' THEN
      IF OLD.running IS FALSE AND record.running IS TRUE THEN
        IF record.executions > 0 THEN
          INSERT INTO skiplock.counters (namespace,day,retries) VALUES (record.namespace,NOW(),1) ON CONFLICT (namespace,day) DO UPDATE SET retries = skiplock.counters.retries + 1;
        ELSE
          INSERT INTO skiplock.counters (namespace,day,dispatches) VALUES (record.namespace,NOW(),1) ON CONFLICT (namespace,day) DO UPDATE SET dispatches = skiplock.counters.dispatches + 1;
        END IF;
      ELSIF OLD.finished_at IS NULL AND record.finished_at IS NOT NULL THEN
        INSERT INTO skiplock.counters (namespace,day,completions) VALUES (record.namespace,NOW(),1) ON CONFLICT (namespace,day) DO UPDATE SET completions = skiplock.counters.completions + 1;
      ELSIF OLD.running IS TRUE AND record.running IS FALSE THEN
        IF record.expired_at IS NOT NULL THEN
          INSERT INTO skiplock.counters (namespace,day,expiries) VALUES (record.namespace,NOW(),1) ON CONFLICT (namespace,day) DO UPDATE SET expiries = skiplock.counters.expiries + 1;
        ELSE
          INSERT INTO skiplock.counters (namespace,day,failures) VALUES (record.namespace,NOW(),1) ON CONFLICT (namespace,day) DO UPDATE SET failures = skiplock.counters.failures + 1;
        END IF;
      END IF;
    END IF;
    PERFORM pg_notify('skiplock::jobs', CONCAT(TG_OP,',',record.id::TEXT,',',record.worker_id::TEXT,',',record.namespace,',',record.job_class,',',record.queue_name,',',record.running::TEXT,',',CAST(EXTRACT(EPOCH FROM record.expired_at) AS FLOAT)::TEXT,',',CAST(EXTRACT(EPOCH FROM record.finished_at) AS FLOAT)::TEXT,',',CAST(EXTRACT(EPOCH FROM CASE WHEN record.scheduled_at IS NULL THEN record.updated_at ELSE record.scheduled_at END) AS FLOAT)::TEXT));
    RETURN NULL;
  END;
$$ LANGUAGE plpgsql
SQL
connection.execute(<<~'SQL')
CREATE OR REPLACE FUNCTION skiplock.notify_workers() RETURNS TRIGGER AS $$
  DECLARE
    record RECORD;
  BEGIN
    IF TG_OP = 'DELETE' THEN
      record = OLD;
    ELSE
      record = NEW;
    END IF;
    PERFORM pg_notify('skiplock::workers', CONCAT(TG_OP,',',record.id::TEXT,',',record.namespace,',',record.hostname,',',record.master::TEXT,',',record.capacity,',',record.pid,',',record.sid,',',CAST(EXTRACT(EPOCH FROM record.created_at) AS FLOAT)::TEXT,',',CAST(EXTRACT(EPOCH FROM record.updated_at) AS FLOAT)::TEXT));
    RETURN NULL;
  END;
$$ LANGUAGE plpgsql;
SQL
connection.execute("CREATE TRIGGER notify_job AFTER INSERT OR UPDATE OR DELETE ON skiplock.jobs FOR EACH ROW EXECUTE PROCEDURE skiplock.notify_jobs()")
connection.execute("CREATE TRIGGER notify_worker AFTER INSERT OR UPDATE OR DELETE ON skiplock.workers FOR EACH ROW EXECUTE PROCEDURE skiplock.notify_workers()")
connection.execute('CREATE UNIQUE INDEX counters_namespace_day ON skiplock.counters (namespace, day)')
