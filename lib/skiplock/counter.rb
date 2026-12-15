module Skiplock
  class Counter < Record
    self.implicit_order_column = 'day'
  end
end