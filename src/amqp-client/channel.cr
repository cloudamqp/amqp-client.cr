require "./connection"
require "./message"
require "./queue"
require "./exchange"
require "sync/exclusive"
require "wait_group"

class AMQP::Client
  class Channel
    private Log = ::Log.for(self)

    @connection : Connection
    @reply_frames = ::Channel(Frame).new
    @basic_get = ::Channel(GetMessage?).new
    @confirm_id = 0_u64
    getter id # Channel ID
    @prefetch_count = 0u16
    @confirm_mode = false
    # Set while the server has paused the channel with channel.flow,
    # closed (and cleared) to wake the publishers waiting on it
    @flow_paused = Atomic(::Channel(Nil)?).new(nil)
    @closed = false

    # :nodoc:
    def initialize(@connection : Connection, @id : UInt16)
    end

    # :nodoc:
    def open
      write Frame::Channel::Open.new(@id)
      expect Frame::Channel::OpenOk
      self
    end

    @on_close : Proc(UInt16, String, Nil)?

    # Callback that will be called if the channel is closed by the server
    def on_close(&blk : UInt16, String ->)
      @on_close = blk
    end

    # Close the channel
    # The *reason* might be logged by the server
    def close(reason = "", code = 200) : Nil
      return if @closed
      @closed = true
      write Frame::Channel::Close.new(@id, code.to_u16, reason, 0, 0)
      @consumers.lock &.each_value(&.close)
      expect Frame::Channel::CloseOk
      cleanup
    end

    # :nodoc:
    def close(frame : Frame::Channel::Close) : Nil
      begin
        write Frame::Channel::CloseOk.new(@id)
      rescue ex
        Log.error(exception: ex) { "Couldn't write CloseOk frame" }
      end
      @closed = true
      @closing_frame = frame
      if on_close = @on_close
        begin
          on_close.call(frame.reply_code, frame.reply_text)
        rescue ex
          Log.error(exception: ex) { "Uncaught exception in on_close block" }
        end
      else
        Log.info { "Channel closed by server: #{frame.inspect}" } unless @on_close
      end
      cleanup
    end

    # Stop/start the flow of messages to consumers
    # Not supported by all brokers
    def flow(active : Bool)
      write Frame::Channel::Flow.new(@id, active)
      expect Frame::Channel::FlowOk
    end

    def closed?
      @closed
    end

    # :nodoc:
    def cleanup
      @closed = true
      @flow_paused.swap(nil).try &.close
      callbacks, waiters = @confirm_lock.synchronize do
        cbs = @unconfirmed_publishes.compact_map { |(_, cb)| cb }
        @unconfirmed_publishes.clear
        w = @confirm_waiters.dup
        @confirm_waiters.clear
        {cbs, w}
      end
      # Outside of @confirm_lock, see process_confirm
      callbacks.each &.call(false)
      waiters.each &.close
      @reply_frames.close
      @basic_get.close
      @pending_consumers.lock do |pending|
        pending.each &.ok.close
        pending.clear
      end
      @consumers.lock do |consumers|
        consumers.each_value &.close
        consumers.clear
      end
    end

    @next_msg_deliver : (Frame::Basic::Deliver | Frame::Basic::Return | Frame::Basic::GetOk)?
    @next_msg_props : AMQ::Protocol::Properties?
    @next_body_io : IO::Memory?
    @next_body_size = 0_u32

    # :nodoc:
    def incoming(frame) # ameba:disable Metrics/CyclomaticComplexity
      case frame
      when Frame::Basic::Deliver,
           Frame::Basic::Return,
           Frame::Basic::GetOk
        @next_msg_deliver = frame
      when Frame::Basic::GetEmpty
        @basic_get.send(nil)
      when Frame::Header
        @next_msg_props = frame.properties
        @next_body_size = frame.body_size.to_u32
        @next_body_io = IO::Memory.new(frame.body_size)
        process_deliver if frame.body_size.zero?
      when Frame::Body
        body_io = @next_body_io.not_nil!
        IO.copy(frame.body, body_io, frame.body_size)
        if body_io.pos == @next_body_size
          body_io.rewind
          process_deliver
        end
      when Frame::Basic::Cancel
        process_cancel(frame.consumer_tag, frame.no_wait?)
      when Frame::Basic::CancelOk
        process_cancel_ok(frame.consumer_tag)
      when Frame::Basic::Ack
        process_confirm(true, frame.delivery_tag, frame.multiple?)
      when Frame::Basic::Nack
        process_confirm(false, frame.delivery_tag, frame.multiple?)
      when Frame::Channel::Flow
        process_flow frame.active?
      when Frame::Channel::Close
        close frame
      when Frame::Basic::ConsumeOk
        # Registered here, before the next frame is read, as the deliveries
        # that follow ConsumeOk can't wait for the fiber that called
        # basic_consume to resume (which, with several threads, they don't)
        if pending = @pending_consumers.lock &.shift?
          @consumers.lock { |consumers| consumers[frame.consumer_tag] = pending.deliveries }
          pending.ok.send frame
        else
          Log.warn { "ConsumeOk without a pending basic_consume: #{frame.consumer_tag}" }
        end
      else
        @reply_frames.send frame
      end
    end

    @on_cancel : Proc(String, Nil)?

    # Callback that will be called if a consumer is cancelled by the server
    # The argument to the callback is the consumer tag
    def on_cancel(&blk : String -> Nil)
      @on_cancel = blk
    end

    private def process_cancel(consumer_tag : String, no_wait : Bool)
      Log.warn { "Consumer #{consumer_tag} cancelled by server" } unless @on_cancel || @closed || @connection.closed?
      begin
        @on_cancel.try &.call(consumer_tag)
      rescue ex
        Log.error(exception: ex) { "Uncaught exception in on_cancel" }
      end
      if deliveries = @consumers.lock &.delete(consumer_tag)
        deliveries.close
      else
        Log.warn { "Consumer tag '#{consumer_tag}' already cancelled" }
      end
      write Frame::Basic::CancelOk.new(@id, consumer_tag) unless no_wait
    end

    private def process_cancel_ok(consumer_tag : String)
      if deliveries = @consumers.lock &.delete(consumer_tag)
        deliveries.close
      end
    end

    private def process_deliver
      case f = @next_msg_deliver
      when Frame::Basic::Deliver
        # Sent outside of the lock, as it blocks while the consumer is full
        if deliveries = @consumers.lock { |consumers| consumers[f.consumer_tag]? }
          msg = DeliverMessage.new(self, f.exchange, f.routing_key,
            f.delivery_tag, @next_msg_props.not_nil!, @next_body_io.not_nil!,
            f.redelivered?)
          begin
            deliveries.send(msg)
          rescue ::Channel::ClosedError
            Log.debug { "Consumer tag '#{f.consumer_tag}' is cancelled" } unless @closed
          end
        else
          Log.debug { "Consumer tag '#{f.consumer_tag}' not found" } unless @closed
        end
      when Frame::Basic::Return
        msg = ReturnedMessage.new(f.reply_code, f.reply_text,
          f.exchange, f.routing_key, @next_msg_props.not_nil!, @next_body_io.not_nil!)
        if on_return = @on_return
          spawn on_return.call(msg), name: "AMQP::Client::Channel#on_return"
        else
          Log.error { "Message returned but no on_return block defined: #{msg.inspect}" }
        end
      when Frame::Basic::GetOk
        msg = GetMessage.new(self, f.exchange, f.routing_key,
          f.delivery_tag, @next_msg_props.not_nil!, @next_body_io.not_nil!,
          f.redelivered?, f.message_count)
        @basic_get.send(msg)
      else
        raise Error.new("BUG: Unexpected process_delivery frame #{f.inspect}")
      end
    ensure
      @next_msg_deliver = nil
      @next_msg_props = nil
      @next_body_io = nil
      @next_body_size = 0_u32
    end

    @on_return : Proc(ReturnedMessage, Nil)?

    # Callback that is called if a published message is returned by the server
    def on_return(&blk : ReturnedMessage -> Nil)
      @on_return = blk
    end

    private def process_flow(active : Bool)
      Log.info { "Channel #{@id} flow #{active ? "resumed" : "paused"} by server" }
      if active
        @flow_paused.swap(nil).try &.close
        write Frame::Channel::FlowOk.new(@id, true)
      else
        raise_if_closed
        # Paused and acked under the write lock, which basic_publish checks
        # the pause under too, so that no publish is written after FlowOk
        @connection.with_lock do |c|
          # Compare-and-set rather than swap, as a repeated Flow(false) must
          # not orphan the channel that publishers are already waiting on
          @flow_paused.compare_and_set(nil, ::Channel(Nil).new)
          c.unsafe_write Frame::Channel::FlowOk.new(@id, false)
        end
      end
    end

    # Waits while the server has paused the channel with channel.flow.
    # Returns when flow is resumed or when the channel is closed.
    private def wait_for_flow : Nil
      # Acquire pairs with the release of the compare-and-set in
      # process_flow, so the ::Channel is fully built before we use it
      @flow_paused.get(:acquire).try &.receive?
    end

    # Publish a *bytes* message, to an *exchange* with *routing_key*
    def basic_publish(bytes : Bytes, exchange : String, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new)
      basic_publish(bytes, bytes.size, exchange, routing_key, mandatory, immediate, properties)
    end

    def basic_publish(bytes : Bytes, exchange : String, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new, &blk : Bool -> Nil)
      basic_publish(bytes, bytes.size, exchange, routing_key, mandatory, immediate, properties, blk)
    end

    # Publish a *string* message, to an *exchange* with *routing_key*
    def basic_publish(string : String, exchange : String, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new)
      basic_publish(string.to_slice, exchange, routing_key, mandatory, immediate, properties)
    end

    def basic_publish(string : String, exchange : String, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new, &blk : Bool -> Nil)
      basic_publish(string.to_slice, string.bytesize, exchange, routing_key, mandatory, immediate, properties, blk)
    end

    # Publish an *io* message, to an *exchange* with *routing_key*
    # Only data from the current position of the IO to the end will be published. The position will be restored after publish.
    def basic_publish(io : (IO::Memory | IO::FileDescriptor), exchange : String, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new)
      pos = io.pos
      begin
        basic_publish(io, io.bytesize - pos, exchange, routing_key, mandatory, immediate, properties)
      ensure
        io.pos = pos
      end
    end

    def basic_publish(io : (IO::Memory | IO::FileDescriptor), exchange : String, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new, &blk : Bool -> Nil)
      pos = io.pos
      begin
        basic_publish(io, io.bytesize - pos, exchange, routing_key, mandatory, immediate, properties, blk)
      ensure
        io.pos = pos
      end
    end

    def basic_publish(body : IO | Bytes, bytesize : Int, exchange : String, routing_key = "",
                      mandatory = false, immediate = false, props properties = Properties.new,
                      &blk : Bool -> Nil) : UInt64
      basic_publish(body, bytesize, exchange, routing_key, mandatory, immediate, properties, blk)
    end

    # Publish a message with a set *bytesize*, to an *exchange* with *routing_key*
    #
    # Blocks while the server has paused the channel with `channel.flow`,
    # until flow is resumed or the channel is closed. A publish from a
    # confirm callback isn't paused, as confirm callbacks run on the
    # connection's read loop, which must stay free to receive the resume.
    def basic_publish(body : IO | Bytes, bytesize : Int, exchange : String, routing_key = "",
                      mandatory = false, immediate = false, props properties = Properties.new,
                      blk : Proc(Bool, Nil)? = nil) : UInt64
      raise_if_publish_closed
      if @connection.read_loop_fiber?
        Log.debug { "Publishing from the read loop on paused channel #{@id}" } if @flow_paused.get(:relaxed)
        msgid = 0_u64
        @connection.with_lock(flush: false) do |c|
          msgid = unsafe_publish(c, body, bytesize, exchange, routing_key, mandatory, immediate, properties, blk)
        end
      else
        msgid = publish_when_flowing(body, bytesize, exchange, routing_key, mandatory, immediate, properties, blk)
      end
      @connection.schedule_flush unless @tx
      msgid
    end

    private def publish_when_flowing(body, bytesize, exchange, routing_key, mandatory, immediate, properties, blk) : UInt64
      loop do
        # Outside of the write lock, as the read loop has to write FlowOk,
        # heartbeats and CloseOk while we wait
        wait_for_flow
        raise_if_publish_closed # woken by a close rather than by a resume
        msgid = nil
        @connection.with_lock(flush: false) do |c|
          # Checked again under the write lock, which process_flow pauses
          # and writes FlowOk under, so a pause that came after the wait
          # stops us here. Relaxed, as the lock orders it.
          next if @flow_paused.get(:relaxed)
          msgid = unsafe_publish(c, body, bytesize, exchange, routing_key, mandatory, immediate, properties, blk)
        end
        return msgid if msgid
      end
    end

    # Raises if the channel or the connection is closed, also when closed by
    # the client or by a network failure, which `raise_if_closed` doesn't,
    # as a publish then would be lost, or close the connection with a
    # CHANNEL_ERROR when published on a channel the client closed
    private def raise_if_publish_closed : Nil
      raise_if_closed
      # The connection first, as closing it closes its channels too
      raise Connection::ClosedException.new("Connection closed", nil) if @connection.closed?
      raise ClosedException.new(nil) if @closed
    end

    # Writes a publish, the caller must hold the connection's write lock
    private def unsafe_publish(c : Connection, body : IO | Bytes, bytesize : Int, exchange : String, routing_key : String,
                               mandatory : Bool, immediate : Bool, properties : Properties, blk : Proc(Bool, Nil)?) : UInt64
      msgid = 0_u64
      if blk && !@confirm_mode
        c.unsafe_write Frame::Confirm::Select.new(@id, true)
        @confirm_mode = true
      end
      # Recorded before the publish is written, and under the write lock so
      # that ids follow the order the server numbers the publishes in, as
      # the read loop can process the confirm before this fiber resumes
      if @confirm_mode
        msgid = @confirm_lock.synchronize do
          id = @confirm_id &+= 1_u64
          @unconfirmed_publishes.push({id, blk})
          id
        end
      end
      c.unsafe_write Frame::Basic::Publish.new(@id, 0_u16, exchange, routing_key, mandatory, immediate)
      c.unsafe_write Frame::Header.new(@id, 60_u16, 0_u16, bytesize.to_u64, properties)
      pos = 0_u32
      body_max = @connection.frame_max - 8
      until pos == bytesize
        length = Math.min(body_max, bytesize.to_u32 - pos)
        case body
        when Bytes
          c.unsafe_write Frame::BytesBody.new(@id, length, body[pos.to_i32, length.to_i32])
        when IO
          c.unsafe_write Frame::Body.new(@id, length, body)
        end
        pos += length
      end
      msgid
    end

    def basic_publish_confirm(msg, exchange, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new) : Bool
      # A WaitGroup rather than enqueue/sleep, as the read loop can call the
      # block (on another thread) before this fiber has gone to sleep
      confirmed = false
      wg = WaitGroup.new(1)
      basic_publish(msg, exchange, routing_key, mandatory, immediate, properties) do |ok|
        confirmed = ok
        wg.done
      end
      wg.wait
      raise_if_closed
      confirmed
    end

    def basic_publish_confirm(io : IO, bytesize : Int, exchange : String, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new) : Bool
      # A WaitGroup rather than enqueue/sleep, as the read loop can call the
      # block (on another thread) before this fiber has gone to sleep
      confirmed = false
      wg = WaitGroup.new(1)
      basic_publish(io, bytesize, exchange, routing_key, mandatory, immediate, properties) do |ok|
        confirmed = ok
        wg.done
      end
      wg.wait
      raise_if_closed
      confirmed
    end

    # Waits until there are no unconfirmed publishes on the channel.
    # Returns false if any publish was nacked since the last call
    def wait_for_confirms : Bool
      ensure_confirm_mode

      # Checked and registered under the lock, as the read loop can process
      # the last confirm (on another thread) between a check and a receive
      waiter = @confirm_lock.synchronize do
        return all_acked? if @unconfirmed_publishes.empty?
        ::Channel(Bool).new(1).tap { |w| @confirm_waiters << w }
      end
      waiter.receive
    end

    @nacked = false

    # Call with @confirm_lock held
    private def all_acked? : Bool
      acked = !@nacked
      @nacked = false
      acked
    end

    @unconfirmed_publishes = Deque(Tuple(UInt64, Proc(Bool, Nil)?)).new
    # Fibers in wait_for_confirms, woken when there are no unconfirmed publishes
    @confirm_waiters = Array(::Channel(Bool)).new
    @confirm_lock = Mutex.new

    # Callbacks are called, and waiters woken, outside of @confirm_lock, as a
    # callback may publish, which takes the connection's write lock and then
    # @confirm_lock
    private def process_confirm(acked : Bool, delivery_tag : UInt64, multiple : Bool)
      callback = nil
      callbacks = nil
      waiters = nil
      all_acked = true
      @confirm_lock.synchronize do
        @nacked ||= !acked
        if !multiple && (first = @unconfirmed_publishes.first?) && first[0] == delivery_tag
          # Confirms mostly come in order, so the first one is usually it
          callback = @unconfirmed_publishes.shift[1]
        elsif multiple
          while (first = @unconfirmed_publishes.first?) && first[0] <= delivery_tag
            if cb = @unconfirmed_publishes.shift[1]
              (callbacks ||= Array(Proc(Bool, Nil)).new) << cb
            end
          end
        elsif idx = @unconfirmed_publishes.bsearch_index { |(confirm_id, _)| confirm_id >= delivery_tag }
          if @unconfirmed_publishes[idx][0] == delivery_tag
            callback = @unconfirmed_publishes.delete_at(idx)[1]
          end
        end
        if @unconfirmed_publishes.empty? && !@confirm_waiters.empty?
          waiters = @confirm_waiters.dup
          @confirm_waiters.clear
          all_acked = all_acked?
        end
      end
      callback.try &.call(acked)
      callbacks.try &.each &.call(acked)
      waiters.try &.each &.send(all_acked)
    end

    private def ensure_confirm_mode
      raise Error.new("Channel not in confirm mode, call `confirm_select` first") unless @confirm_mode
    end

    # Get a single message from a *queue*
    # The message must eventually be acked or rejected if *no_ack* is false
    def basic_get(queue : String, no_ack = true) : GetMessage?
      write Frame::Basic::Get.new(@id, 0_u16, queue, no_ack)
      @basic_get.receive
    rescue ex : ::Channel::ClosedError
      raise_if_closed(cause: ex)
      raise ex
    end

    # :nodoc:
    def has_subscriber?(consumer_tag)
      @consumers.lock &.has_key?(consumer_tag)
    end

    private alias Deliveries = ::Channel(DeliverMessage)

    @consumers = Sync::Exclusive(Hash(String, Deliveries)).new(Hash(String, Deliveries).new)
    # Consumers waiting for their ConsumeOk, in the order basic.consume was sent
    # A basic_consume waiting for its ConsumeOk, which the read loop sends to
    # *ok* rather than @reply_frames, so that concurrent calls on a channel
    # each get their own
    private record PendingConsumer, deliveries : Deliveries, ok : ::Channel(Frame::Basic::ConsumeOk)

    @pending_consumers = Sync::Exclusive(Deque(PendingConsumer)).new(Deque(PendingConsumer).new)

    # Consume messages from a *queue*
    #
    # * Make sure to eventually ack or reject each message if *no_ack* is false
    # * The *exclusive* flags ensures that only a single consumer receives messages from the queue at the time
    # * The method will *block* if the flag is set, until the consumer/channel/connection is closed or the callback raises an exception
    # * To let multiple fibers process messages increase *work_pool*
    # Make sure to handle all exceptions in the consume block,
    # as unhandeled exceptions will cause the channel to be closed (to prevent dangling unacked messages and exception floods).
    def basic_consume(queue, tag = "", no_ack = true, exclusive = false,
                      block = false, args arguments = Arguments.new, work_pool = 1,
                      &blk : DeliverMessage -> Nil)
      raise ArgumentError.new("Max allowed work_pool is 1024") if work_pool > 1024
      raise ArgumentError.new("At least one worker required") if work_pool < 1

      # The read loop adds the consumer to @consumers when it reads ConsumeOk.
      # Queued under the write lock, so that the queue is in the order the
      # basic.consume frames are written, which the ConsumeOks come in.
      deliveries = Deliveries.new(@prefetch_count.to_i32)
      pending = PendingConsumer.new(deliveries, ::Channel(Frame::Basic::ConsumeOk).new(1))
      raise_if_closed
      @connection.with_lock do |c|
        @pending_consumers.lock &.push(pending)
        c.unsafe_write Frame::Basic::Consume.new(@id, 0_u16, queue, tag, false, no_ack, exclusive, false, arguments)
      end
      ok = begin
        pending.ok.receive
      rescue ex : ::Channel::ClosedError
        raise_if_closed(ex)
        raise Error.new("BUG: Channel::ClosedError but not closing frame")
      end
      done = ::Channel(Exception?).new
      work_pool.times do |i|
        spawn consume(ok.consumer_tag, deliveries, done, i, !block, blk),
          name: "AMQPconsumer##{ok.consumer_tag} ##{i}"
      end
      if block
        work_pool.times do
          if ex = done.receive
            done.close
            raise ex
          end
        end
        raise_if_closed
      else
        done.close
      end
      ok.consumer_tag
    end

    def basic_consume(queue, tag = "", no_ack = true, exclusive = false,
                      block = false, args arguments : NamedTuple = NamedTuple.new, work_pool = 1,
                      &blk : DeliverMessage -> Nil)
      basic_consume(queue, tag, no_ack, exclusive, block, Arguments.new(arguments), work_pool, &blk)
    end

    private def consume(consumer_tag, deliveries, done, i, log_errors, blk)
      Log.context.set channel_id: @id.to_i, consumer: consumer_tag, worker: i
      while msg = deliveries.receive?
        begin
          blk.call(msg)
        rescue ex
          if log_errors
            Log.error(exception: ex) { "Uncaught exception in consumer, closing channel" }
          end
          close("Uncaught exception in consumer #{consumer_tag}", 500) rescue nil
          done.send(ex) rescue nil
          return
        end
      end
      done.send(nil) rescue nil
    end

    # Cancel the consumer with the *consumer_tag*
    # Even with *no_wait* = false the method will return immediately, but outstanding deliveries will be processed.
    def basic_cancel(consumer_tag, no_wait = false) : Nil
      if has_subscriber?(consumer_tag)
        write Frame::Basic::Cancel.new(@id, consumer_tag, no_wait)
        if no_wait
          if deliveries = @consumers.lock &.delete(consumer_tag)
            deliveries.close
          end
        end
      else
        Log.info { "Consumer tag '#{consumer_tag}' already cancelled" }
      end
    end

    # Acknowledge a message with *delivery_tag*,
    # or all message up and including *delivery_tag* if *multiple* set set
    def basic_ack(delivery_tag : UInt64, multiple = false) : Nil
      write_coalesced Frame::Basic::Ack.new(@id, delivery_tag, multiple)
    end

    # Reject a message with *delivery_tag*, optionally *requeue* it
    def basic_reject(delivery_tag : UInt64, requeue = false) : Nil
      write_coalesced Frame::Basic::Reject.new(@id, delivery_tag, requeue)
    end

    # Reject a message with *delivery_tag*, optionally *requeue* it
    # Reject all message up to and including *delivery_tag* if *multiple* is true
    def basic_nack(delivery_tag : UInt64, requeue = false, multiple = false) : Nil
      write_coalesced Frame::Basic::Nack.new(@id, delivery_tag, multiple, requeue)
    end

    # Set prefetch limit to *count* messages,
    # no more messages will be delivered to the consumer until one or more message have been acknowledged or rejected
    def basic_qos(count, global = false) : Nil
      write Frame::Basic::Qos.new(@id, 0_u32, count.to_u16, global)
      expect Frame::Basic::QosOk
      @prefetch_count = count.to_u16
    end

    # Alias for `basic_qos`
    def prefetch(count, global = false) : Nil
      basic_qos(count, global)
    end

    # Declares a temporary queue, which won't be durable and auto-deleted when not used anymore
    def queue
      q = queue_declare("", durable: false, auto_delete: true, exclusive: true)
      Queue.new(self, q[:queue_name])
    end

    # Declares a queue with a name, by default durable and not auto-deleted
    def queue(name : String, passive = false, durable = true, exclusive = false, auto_delete = false, args arguments = Arguments.new)
      q = queue_declare(name, passive, durable, exclusive, auto_delete, false, arguments)
      Queue.new(self, q[:queue_name])
    end

    def queue(name : String, passive = false, durable = true, exclusive = false, auto_delete = false, args arguments : NamedTuple = NamedTuple.new)
      queue(name, passive, durable, exclusive, auto_delete, Arguments.new(arguments))
    end

    # Declare a queue with *name*
    # *passive* will raise if the queue doesn't already exists, other arguments are ignored
    # *durable* will make the queue durable on the server (note that messages have have the persistent flag set to make the messages persistent)
    # *exclusive* will make the queue exclusive to the channel and will be deleted when the channel is closed
    # *auto_delete* will delete the queue when the last consumer as stopped consuming
    # *no_wait* will cause the method to return without waiting for a confirmation from the server
    def queue_declare(name : String, passive = false,
                      durable = name.empty? ? false : true,
                      exclusive = name.empty? ? true : false,
                      auto_delete = name.empty? ? true : false,
                      no_wait = false,
                      args arguments = Arguments.new)
      write Frame::Queue::Declare.new(@id, 0_u16, name, passive, durable, exclusive, auto_delete, no_wait, arguments)
      if no_wait
        {
          queue_name:     name,
          message_count:  0u32,
          consumer_count: 0u32,
        }
      else
        f = expect Frame::Queue::DeclareOk
        {
          queue_name:     f.queue_name,
          message_count:  f.message_count,
          consumer_count: f.consumer_count,
        }
      end
    end

    def queue_declare(name : String, passive = false,
                      durable = name.empty? ? false : true,
                      exclusive = name.empty? ? true : false,
                      auto_delete = name.empty? ? true : false,
                      no_wait = false,
                      args arguments : NamedTuple = NamedTuple.new)
      queue_declare(name, passive, durable, exclusive, auto_delete, no_wait, Arguments.new(arguments))
    end

    # Delete a queue
    def queue_delete(name : String, if_unused = false, if_empty = false, no_wait = false)
      write Frame::Queue::Delete.new(@id, 0_u16, name, if_unused, if_empty, no_wait)
      if no_wait
        {message_count: 0u32}
      else
        f = expect Frame::Queue::DeleteOk
        {message_count: f.message_count}
      end
    end

    # Purge/empty a queue, will return the number of messages deleted
    def queue_purge(name : String, no_wait = false)
      write Frame::Queue::Purge.new(@id, 0_u16, name, no_wait)
      if no_wait
        {message_count: 0u32}
      else
        f = expect Frame::Queue::PurgeOk
        {message_count: f.message_count}
      end
    end

    # Bind a *queue* to an *exchange*, with a *routing_key* and optionally some *arguments*
    def queue_bind(queue : String, exchange : String, routing_key : String, no_wait = false, args arguments = Arguments.new) : Nil
      write Frame::Queue::Bind.new(@id, 0_u16, queue, exchange, routing_key, no_wait, arguments)
      expect Frame::Queue::BindOk unless no_wait
    end

    def queue_bind(queue : String, exchange : String, routing_key : String, no_wait = false, args arguments : NamedTuple = NamedTuple.new) : Nil
      queue_bind(queue, exchange, routing_key, no_wait, Arguments.new(arguments))
    end

    # Unbind a *queue* from an *exchange*, with a *routing_key* and optionally some *arguments*
    def queue_unbind(queue : String, exchange : String, routing_key : String, args arguments = Arguments.new) : Nil
      write Frame::Queue::Unbind.new(@id, 0_u16, queue, exchange, routing_key, arguments)
      expect Frame::Queue::UnbindOk
    end

    def queue_unbind(queue : String, exchange : String, routing_key : String, args arguments : NamedTuple = NamedTuple.new) : Nil
      queue_unbind(queue, exchange, routing_key, Arguments.new(arguments))
    end

    def topic_exchange(name = "amq.topic", passive = true)
      exchange(name, "topic", passive)
    end

    def fanout_exchange(name = "amq.fanout", passive = true)
      exchange(name, "fanout", passive)
    end

    def header_exchange(name = "amq.header", passive = true)
      exchange(name, "header", passive)
    end

    def direct_exchange(name = "amq.direct", passive = true)
      exchange(name, "direct", passive)
    end

    def default_exchange
      Exchange.new(self, "")
    end

    # Convinence method for Exchange handling
    def exchange(name, type, passive = false, durable = true,
                 internal = false, auto_delete = false, args arguments = Arguments.new)
      exchange_declare(name, type, passive, durable, internal, auto_delete, false, arguments)
      Exchange.new(self, name)
    end

    def exchange(name, type, passive = false, durable = true,
                 internal = false, auto_delete = false, args arguments : NamedTuple = NamedTuple.new)
      exchange(name, type, passive, durable, internal, auto_delete, Arguments.new(arguments))
    end

    # Declares an exchange
    def exchange_declare(name : String, type : String, passive = false,
                         durable = true, internal = false, auto_delete = false,
                         no_wait = false, args arguments = Arguments.new) : Nil
      return if name.empty? # the default exchange cannot be declared
      write Frame::Exchange::Declare.new(@id, 0_u16, name, type, passive,
        durable, auto_delete, internal,
        no_wait, arguments)
      expect Frame::Exchange::DeclareOk unless no_wait
    end

    def exchange_declare(name : String, type : String, passive = false,
                         durable = true, internal = false, auto_delete = false,
                         no_wait = false, args arguments : NamedTuple = NamedTuple.new) : Nil
      exchange_declare(name, type, passive, durable, internal, auto_delete, no_wait, Arguments.new(arguments))
    end

    # Deletes an exchange
    def exchange_delete(name, if_unused = false, no_wait = false) : Nil
      write Frame::Exchange::Delete.new(@id, 0_u16, name, if_unused, no_wait)
      expect Frame::Exchange::DeleteOk unless no_wait
    end

    # Bind an exchange to another exchange
    def exchange_bind(source : String, destination : String, routing_key : String, no_wait = false, args arguments = Arguments.new) : Nil
      write Frame::Exchange::Bind.new(@id, 0_u16, destination, source, routing_key, no_wait, arguments)
      expect Frame::Exchange::BindOk unless no_wait
    end

    def exchange_bind(source : String, destination : String, routing_key : String, no_wait = false, args arguments : NamedTuple = NamedTuple.new) : Nil
      exchange_bind(source, destination, routing_key, no_wait, Arguments.new(arguments))
    end

    # Unbind an exchange from another exchange
    def exchange_unbind(source : String, destination : String, routing_key : String, no_wait = false, args arguments = Arguments.new) : Nil
      write Frame::Exchange::Unbind.new(@id, 0_u16, destination, source, routing_key, no_wait, arguments)
      expect Frame::Exchange::UnbindOk unless no_wait
    end

    def exchange_unbind(source : String, destination : String, routing_key : String, no_wait = false, args arguments : NamedTuple = NamedTuple.new) : Nil
      exchange_unbind(source, destination, routing_key, no_wait, Arguments.new(arguments))
    end

    # Sets the channel in publish confirm mode, each published message will be acked or nacked
    def confirm_select(no_wait = false) : Nil
      return if @confirm_mode
      write Frame::Confirm::Select.new(@id, no_wait)
      expect Frame::Confirm::SelectOk unless no_wait
      @confirm_mode = true
    end

    # Tell the broker to either deliver all unacknowledge messages again if *requeue* is false or rejecting all if *requeue* is true
    #
    # Unacknowledged messages retrived by `basic_get` are requeued regardless.
    def basic_recover(requeue : Bool) : Nil
      write Frame::Basic::Recover.new(@id, requeue)
      expect Frame::Basic::RecoverOk
    end

    @tx = false

    # Set the Channel in transaction mode
    def tx_select : Nil
      return if @tx
      write Frame::Tx::Select.new(@id)
      expect Frame::Tx::SelectOk
      @tx = true
    end

    # Commit a transaction
    def tx_commit : Nil
      write Frame::Tx::Commit.new(@id)
      expect Frame::Tx::CommitOk
    end

    # Rollback a transaction
    def tx_rollback : Nil
      write Frame::Tx::Rollback.new(@id)
      expect Frame::Tx::RollbackOk
    end

    # Commits a transaction if the block returns,
    # rolls back the transaction if the block raises an exception
    def transaction(&)
      tx_select
      begin
        yield
      rescue ex
        tx_rollback
        raise ex
      else
        tx_commit
      end
    end

    private def write(frame)
      raise_if_closed
      @connection.write frame
    end

    private def write_coalesced(frame)
      raise_if_closed
      @connection.write_coalesced frame
    end

    private def next_frame : Frame
      @reply_frames.receive
    rescue ex : ::Channel::ClosedError
      raise_if_closed(ex)
      raise Error.new("BUG: Channel::ClosedError but not closing frame")
    end

    private macro expect(clz)
      frame = next_frame
      frame.as?({{ clz }}) || raise Error::UnexpectedFrame.new(frame)
    end

    private def raise_if_closed(cause ex : Exception? = nil)
      if frame = @closing_frame
        raise ClosedException.new frame, cause: ex
      end
      if frame = @connection.closing_frame
        raise Connection::ClosedException.new frame, cause: ex
      end
    end

    def inspect(io : IO) : Nil
      io << "#<" << self.class.name << " @id=" << @id << '>'
    end
  end
end
