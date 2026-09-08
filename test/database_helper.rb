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
    id uuid PRIMARY KEY,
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
    id uuid PRIMARY KEY,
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
