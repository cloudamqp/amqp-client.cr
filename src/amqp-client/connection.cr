require "socket"
require "openssl"
require "amq-protocol"
require "./errors"
require "./channel"
require "../amqp-client"

class AMQP::Client
  class Connection
    private Log = ::Log.for(self)

    @reply_frames = ::Channel(Frame).new
    getter closing_frame : Frame::Connection::Close?
    getter channel_max, frame_max
    # Returns `true` after the connection closes for any reason: a clean
    # close, a close from the server, or a transport failure. See `#on_close`
    # and `#on_disconnect` for the related callbacks.
    getter? closed = false
    getter? blocked = false

    protected def initialize(@io : UNIXSocket | TCPSocket | OpenSSL::SSL::Socket::Client | WebSocketIO,
                             @socket : Socket?,
                             @channel_max : UInt16, @frame_max : UInt32, @heartbeat : UInt16)
      spawn read_loop, name: "AMQP::Client#read_loop"
      spawn heartbeat_loop, name: "AMQP::Client#heartbeat_loop" if @heartbeat.positive?
      spawn flush_loop, name: "AMQP::Client#flush_loop"
    end

    @channels = Hash(UInt16, Channel).new
    @channels_lock = Mutex.new

    # Opens a channel
    def channel(id : Int? = nil)
      ch = nil
      @channels_lock.synchronize do
        if id
          raise "channel_max reached" if @channel_max.positive? && id > @channel_max
          if ch = @channels.fetch(id, nil)
            return ch
          else
            ch = @channels[id] = Channel.new(self, id)
          end
        end
        range = @channel_max.zero? ? (1_u16..UInt16::MAX) : (1_u16..@channel_max)
        range.each do |i|
          next if @channels.has_key? i
          ch = @channels[i] = Channel.new(self, i)
          break
        end
      end
      raise "channel_max reached" if ch.nil?
      # We must open the channel outside of the lock to avoid deadlocks
      ch.open
    end

    def channel(& : Channel -> _)
      ch = channel
      yield ch
    ensure
      ch.try &.close
    end

    @update_secret_ok = ::Channel(Nil).new

    def update_secret(secret : String, reason : String) : Nil
      write Frame::Connection::UpdateSecret.new(secret, reason)
      @update_secret_ok.receive
    rescue ::Channel::ClosedError
      raise_closed
    end

    @on_close : Proc(UInt16, String, Nil)?

    # Callback called when the server closes the `Connection`
    # with an AMQP `Connection.Close` method frame.
    #
    # NOTE: The client does not call this callback after a transport failure,
    # for example a timeout or a network partition. Use `#on_disconnect` for
    # those failures.
    def on_close(&blk : UInt16, String ->)
      @on_close = blk
    end

    @on_disconnect : Proc(Exception, Nil)?

    # Callback called when the `Connection` is lost without an AMQP
    # `Connection.Close` frame from the server: the read loop got an
    # `IO::Error` or an `OpenSSL::Error`, or a frame that it could not read.
    def on_disconnect(&blk : Exception ->)
      @on_disconnect = blk
    end

    @on_blocked : Proc(String, Nil)?
    @on_unblocked : Proc(Nil)?

    # Callback called when server is blocked, first argument is the reason from the server
    def on_blocked(&blk : String ->)
      @on_blocked = blk
    end

    # Callback for when the server is unblocked again
    def on_unblocked(&blk : ->)
      @on_unblocked = blk
    end

    private def read_loop
      stream = AMQ::Protocol::Stream.new(@io, frame_max: @frame_max)
      loop do
        stream.next_frame do |f|
          Log.debug { "recv #{f.inspect}" }
          case f
          when Frame::Connection::Close
            process_close(f)
            return
          when Frame::Connection::CloseOk
            begin
              @reply_frames.send f
            rescue ::Channel::ClosedError
              Log.debug { "CloseOk ignored by user" }
            end
            return
          when Frame::Connection::Blocked
            Log.info { "Blocked by server, reason: #{f.reason}" }
            @blocked = true
            @on_blocked.try &.call(f.reason)
          when Frame::Connection::Unblocked
            Log.info { "Unblocked by server" }
            @blocked = false
            @on_unblocked.try &.call
          when Frame::Connection::UpdateSecretOk
            @update_secret_ok.send nil
          when Frame::Heartbeat
            # Any frame resets the read timeout, heartbeat_loop sends our heartbeats
          else
            process_channel_frame(f)
          end
        end
      rescue ex : IO::Error | OpenSSL::Error
        shutdown_socket
        ex = heartbeat_timeout(ex) if ex.is_a?(IO::TimeoutError)
        notify_disconnected lost(ex)
        break
      rescue ex
        shutdown_socket
        notify_disconnected close_with(ClosedException.new("Connection closed: #{ex.message}", ex))
        break
      end
    ensure
      @closed = true
      close_io
      @flush_signal.close
      @heartbeat_stop.close
      @reply_frames.close
      @update_secret_ok.close
      @channels_lock.synchronize do
        @channels.each_value &.cleanup
        @channels.clear
      end
    end

    private def heartbeat_timeout(ex : IO::TimeoutError) : IO::TimeoutError
      IO::TimeoutError.new("No frame from the server in #{@heartbeat.to_i32 * 2}s (heartbeat timeout)", ex)
    end

    private def notify_disconnected(reason : ClosedException)
      return if reason.client_initiated?
      ex = reason.cause || reason
      if on_disconnect = @on_disconnect
        begin
          on_disconnect.call(ex)
        rescue e
          Log.error(exception: e) { "Uncaught exception in on_disconnect block" }
        end
      else
        Log.error(exception: ex) { "connection closed unexpectedly: #{ex.message}" }
      end
    end

    private def process_close(f)
      @closing_frame = f
      close_with ClosedException.new(f)
      if on_close = @on_close
        begin
          on_close.call(f.reply_code, f.reply_text)
        rescue ex
          Log.error(exception: ex) { "Uncaught exception in on_close block" }
        end
      else
        Log.info { "Connection closed by server: #{f.reply_text} (code #{f.reply_code})" }
      end
      begin
        write_close_frame Frame::Connection::CloseOk.new
      rescue ex
        Log.error(exception: ex) { "Couldn't write CloseOk frame" }
      end
    end

    private def process_channel_frame(f)
      ch = case f
           when Frame::Channel::Close, Frame::Channel::CloseOk
             @channels_lock.synchronize do
               @channels.delete f.channel
             end
           else
             @channels.fetch(f.channel, nil)
           end
      if ch
        ch.incoming f
      else
        Log.error { "Channel #{f.channel} not open for frame #{f.inspect}" }
      end

      case f
      when Frame::Channel::Close, Frame::Channel::CloseOk
        @channels_lock.synchronize do
          @channels.delete f.channel
        end
      end
    end

    # Sends a heartbeat each `heartbeat / 2` seconds in which no other frame was written
    private def heartbeat_loop
      interval = @heartbeat.seconds / 2
      loop do
        select
        when @heartbeat_stop.receive? then break
        when timeout(interval)
        end
        next if @wrote.swap(false)
        write Frame::Heartbeat.new
        # Our own heartbeat must not skip the next one
        @wrote.set(false)
      end
    rescue ex : Error | IO::Error | OpenSSL::Error
      # read_loop reports the broken connection
      Log.debug(exception: ex) { "Could not send heartbeat" }
    end

    @heartbeat_stop = ::Channel(Nil).new
    @write_lock = Mutex.new
    # Atomic because writers and heartbeat_loop can run on different threads
    @wrote = Atomic(Bool).new(false)

    # :nodoc:
    def write(frame : Frame)
      with_lock &.unsafe_write(frame)
    end

    # :nodoc:
    # For frames written at a high rate, such as acks. They are flushed
    # by the flush loop, together with the frames written after them.
    def write_coalesced(frame : Frame)
      with_lock(flush: false, &.unsafe_write(frame))
      schedule_flush
    end

    # :nodoc:
    # Call from `#with_lock`, which checks that the connection is open. Not
    # checked per frame, as a close must not cut a message short
    def unsafe_write(frame : Frame) : Nil
      begin
        @io.write_bytes frame, ::IO::ByteFormat::NetworkEndian
      rescue ex
        raise Error.new(cause: ex)
      end
      Log.debug { "sent #{frame.inspect}" }
    end

    # The close reason is set before the Close or CloseOk frame is written,
    # so that no other call writes after it, so this skips the closed check
    private def write_close_frame(frame : Frame) : Nil
      @write_lock.synchronize do
        unsafe_write frame
        @io.flush
      end
    end

    # Why the connection closed: the server closed it, the client closed it,
    # or the connection was lost. Set before the channels are cleaned up, so
    # that the calls they wake up raise it.
    @close_reason = Atomic(ClosedException?).new(nil)

    # :nodoc:
    def close_reason : ClosedException?
      @close_reason.get
    end

    # The first reason wins: a failed flush, or a close by the client, makes
    # the read loop fail too
    private def close_with(reason : ClosedException) : ClosedException
      current, _ = @close_reason.compare_and_set(nil, reason)
      current || reason
    end

    private def lost(ex : Exception) : ClosedException
      close_with ClosedException.new("Connection lost: #{ex.message}", ex)
    end

    # :nodoc:
    # Raises a copy, so that each raise gets its own backtrace
    def raise_if_closed : Nil
      if reason = close_reason
        raise reason.dup
      end
    end

    private def raise_closed : NoReturn
      raise_if_closed
      raise ClosedException.new("Connection closed")
    end

    # :nodoc:
    def with_lock(flush = true, & : self -> _)
      @write_lock.synchronize do
        raise_if_closed
        yield self
        self.flush if flush
      end
    end

    # Call with @write_lock held. The read loop reports the lost connection
    private def flush : Nil
      @io.flush
      # Buffered frames are not sent, so only a flush stops a heartbeat
      @wrote.set(true)
    rescue ex : IO::Error | OpenSSL::Error
      reason = lost(ex)
      @io.close rescue nil
      raise reason.dup
    end

    @flush_pending = Atomic(Bool).new(false)
    # Not Channel(Nil), as its receive? returns nil for a signal too
    @flush_signal = ::Channel(Bool).new(1)

    # :nodoc:
    def schedule_flush : Nil
      return if @flush_pending.swap(true)
      @flush_signal.send(true)
    rescue ::Channel::ClosedError
    end

    private def flush_loop
      while @flush_signal.receive?
        # Cleared before flushing, so a write during the flush signals again
        @flush_pending.set(false)
        @write_lock.synchronize do
          next if @closed
          @io.flush
          @wrote.set(true)
        end
      end
    rescue ex
      return if @closed
      lost(ex)
      close_io # the read loop then reports the flush error
    end

    # Makes a write that waits on a full send buffer raise. It holds the
    # write lock, so this is called without it. Only for a broken connection,
    # as TLS can't send its close_notify afterwards
    private def shutdown_socket : Nil
      @socket.try &.close_write rescue nil
    end

    # Under the write lock, as the read loop and `#close` can both close the
    # socket, on different threads, while frames are written
    private def close_io : Nil
      @write_lock.synchronize do
        @io.close rescue nil
        # WebSocketIO#close raises before it closes the socket if its close frame can't be sent
        @socket.try &.close rescue nil
      end
    end

    # Close the connection the server.
    #
    # The *reason* might be logged by the server
    def close(reason = "", no_wait = false)
      # Outside of the begin block, as its ensure would close the socket
      # under a close that is still waiting for CloseOk
      return if @closed
      @closed = true
      close_with ClosedException.new("Connection closed by client", client_initiated: true)
      begin
        Log.debug { "Closing connection" }
        write_close_frame Frame::Connection::Close.new(200_u16, reason, 0_u16, 0_u16)
        return if no_wait
        while frame = @reply_frames.receive?
          if frame.as?(Frame::Connection::CloseOk)
            Log.debug { "Server confirmed close" }
            return
          end
        end
        Log.debug { "Server didn't confirm close" }
      rescue IO::Error
        Log.info { "Socket already closed, can't send close frame" }
      ensure
        @flush_signal.close
        @heartbeat_stop.close
        @reply_frames.close
        close_io
        @channels_lock.synchronize do
          @channels.each_value &.cleanup
          @channels.clear
        end
      end
    end

    # Connection negotiation
    def self.start(io : UNIXSocket | TCPSocket | OpenSSL::SSL::Socket::Client | WebSocketIO,
                   user, password, vhost, channel_max, frame_max, heartbeat, connection_information,
                   name = File.basename(PROGRAM_NAME), auth_mechanism = "PLAIN",
                   socket : Socket? = io.as?(Socket))
      io.read_timeout = 60.seconds
      connection_information.name ||= name
      stream = AMQ::Protocol::Stream.new(io, frame_max: frame_max)
      start(stream, user, password, connection_information, auth_mechanism)
      channel_max, frame_max, heartbeat = tune(stream, channel_max, frame_max, heartbeat)
      open(AMQ::Protocol::Stream.new(io, frame_max: frame_max), vhost)
      # The server sends a frame at least every heartbeat, so 2 missed heartbeats is a dead peer
      io.read_timeout = heartbeat.zero? ? nil : heartbeat.seconds * 2
      new(io, socket, channel_max, frame_max, heartbeat)
    rescue ex
      case ex
      when IO::EOFError
        raise ClosedException.new("Connection closed by server", ex)
      when ClosedException
        io.write_bytes(Frame::Connection::CloseOk.new, IO::ByteFormat::NetworkEndian) rescue nil
      end
      io.close rescue nil
      socket.try &.close rescue nil
      raise ex
    end

    private def self.start(io, user, password, connection_information, auth_mechanism = "PLAIN")
      auth_mechanism = auth_mechanism.upcase
      io.write AMQ::Protocol::PROTOCOL_START_0_9_1.to_slice
      io.flush
      io.next_frame { |f| f.as?(Frame::Connection::Start) || raise Error::UnexpectedFrame.new(f) }
      props = Arguments.new({
        connection_name:  connection_information.name,
        product:          connection_information.product,
        platform:         connection_information.platform,
        product_version:  connection_information.product_version,
        platform_version: connection_information.platform_version,
        capabilities:     Arguments.new({
          "publisher_confirms":           true,
          "exchange_exchange_bindings":   true,
          "basic.nack":                   true,
          "per_consumer_qos":             true,
          "authentication_failure_close": true,
          "consumer_cancel_notify":       true,
          "connection.blocked":           true,
        }),
      })
      user = URI.decode_www_form(user)
      password = URI.decode_www_form(password)
      plain_response = "\u0000#{user}\u0000#{password}"
      response =
        case auth_mechanism
        when "EXTERNAL" then ""
        when "PLAIN"    then plain_response
        else                 raise Error.new("Unsupported authentication mechanism: #{auth_mechanism.inspect}")
        end
      io.write_bytes(Frame::Connection::StartOk.new(props, auth_mechanism, response, ""),
        IO::ByteFormat::NetworkEndian)
      io.flush
    end

    private def self.tune(io, channel_max, frame_max, heartbeat)
      tune = case f = io.next_frame
             when Frame::Connection::Tune  then f
             when Frame::Connection::Close then raise ClosedException.new(f)
             else                               raise Error::UnexpectedFrame.new(f)
             end

      negotiated_channel_max = tune.channel_max
      if channel_max > 0
        if negotiated_channel_max == 0
          negotiated_channel_max = channel_max
        else
          negotiated_channel_max = Math.min(channel_max, negotiated_channel_max)
        end
      end

      frame_max = tune.frame_max.zero? ? frame_max : Math.min(tune.frame_max, frame_max)
      io.write_bytes Frame::Connection::TuneOk.new(channel_max: negotiated_channel_max,
        frame_max: frame_max,
        heartbeat: heartbeat),
        IO::ByteFormat::NetworkEndian
      {negotiated_channel_max, frame_max, heartbeat}
    end

    private def self.open(io, vhost)
      io.write_bytes Frame::Connection::Open.new(vhost), IO::ByteFormat::NetworkEndian
      io.flush
      io.next_frame do |f|
        case f
        when Frame::Connection::OpenOk then f
        when Frame::Connection::Close
          raise ClosedException.new(f)
        else
          raise Error::UnexpectedFrame.new(f)
        end
      end
    end
  end
end
