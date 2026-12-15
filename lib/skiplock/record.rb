module Skiplock
  # The base of skiplock's own models (Job, Worker, Counter). Unconfigured, it
  # uses ActiveRecord::Base's connection, as before. An app that routes its
  # models elsewhere (replication to a primary, sharding) can pin the queue to
  # its own database explicitly, e.g. in an initializer:
  #   Skiplock::Record.connects_to database: { writing: :queue }
  class Record < ActiveRecord::Base
    self.abstract_class = true
  end
end
