require "./spec_helper"

private def fake_amqp_server(&after_open : TCPSocket -> Nil) : Int32
  server = TCPServer.new("127.0.0.1", 0)
  port = server.local_address.port
  format = IO::ByteFormat::NetworkEndian

  spawn(name: "fake-amqp-server") do
    sock = server.accept
    sock.read_fully(Bytes.new(8))
    sock.write_bytes(AMQ::Protocol::Frame::Connection::Start.new, format)
    sock.flush
    AMQ::Protocol::Stream.new(sock).next_frame { |_f| } # StartOk
    sock.write_bytes(AMQ::Protocol::Frame::Connection::Tune.new, format)
    sock.flush
    AMQ::Protocol::Stream.new(sock).next_frame { |_f| } # TuneOk
    AMQ::Protocol::Stream.new(sock).next_frame { |_f| } # Open
    sock.write_bytes(AMQ::Protocol::Frame::Connection::OpenOk.new, format)
    sock.flush
    after_open.call(sock)
  ensure
    sock.try &.close
    server.close
  end

  port
end

private class ProxySwitch
  property? frozen = false
end

private def proxy_pipe(from : TCPSocket, to : TCPSocket, switch : ProxySwitch) : Nil
  spawn(name: "freezable-proxy-pipe") do
    buf = Bytes.new(4096)
    while (n = from.read(buf)) > 0
      while switch.frozen?
        sleep 10.milliseconds
      end
      to.write(buf[0, n])
    end
  rescue IO::Error
    # one side closed, the test is over
  end
end

# Forwards one connection to *upstream_port* until *switch* is frozen, then stops
# forwarding in both directions but keeps the sockets open, like a dead peer.
private def freezable_proxy(upstream_port : Int32, switch : ProxySwitch) : Int32
  server = TCPServer.new("127.0.0.1", 0)
  spawn(name: "freezable-proxy") do
    client = server.accept
    begin
      upstream = TCPSocket.new(AMQP::Client::AMQP_HOST, upstream_port)
    rescue ex
      client.close
      raise ex
    end
    proxy_pipe(client, upstream, switch)
    proxy_pipe(upstream, client, switch)
  ensure
    server.close
  end
  server.local_address.port
end

private def fake_amqp_server_that_closes(done : ::Channel(Nil)) : Int32
  fake_amqp_server do |sock|
    sock.close
    done.send nil
  end
end

# A message body that has the connection closed, by another fiber, while it is read
private class ClosingBody < IO
  def initialize(@conn : AMQP::Client::Connection)
    @closing = false
  end

  def read(slice : Bytes) : Int32
    unless @closing
      @closing = true
      conn = @conn
      spawn { conn.close(no_wait: true) }
      until conn.close_reason
        Fiber.yield
      end
    end
    slice.size
  end

  def write(slice : Bytes) : Nil
    raise IO::Error.new("read only")
  end
end

describe AMQP::Client::Connection do
  describe "network-level disconnect" do
    it "invokes on_disconnect with the exception when read_loop sees IO::Error" do
      done = ::Channel(Nil).new
      port = fake_amqp_server_that_closes(done)

      callback_received = ::Channel(Exception).new(1)
      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      conn.on_disconnect do |ex|
        callback_received.send(ex)
      end
      done.receive

      select
      when ex = callback_received.receive
        ex.should be_a(IO::Error)
      when timeout(2.seconds)
        fail "on_disconnect was not invoked within 2s of peer disconnect"
      end

      conn.closed?.should be_true
    end

    it "does not invoke on_close on a network-level disconnect" do
      done = ::Channel(Nil).new
      port = fake_amqp_server_that_closes(done)

      on_close_received = ::Channel({UInt16, String}).new(1)
      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      conn.on_close do |code, text|
        on_close_received.send({code, text})
      end
      done.receive

      30.times do
        break if conn.closed?
        sleep 50.milliseconds
      end
      conn.closed?.should be_true

      select
      when on_close_received.receive
        fail "on_close should not fire on network-level disconnect"
      when timeout(200.milliseconds)
        # expected
      end
    end

    it "invokes on_disconnect when a flush fails, though reads still work" do
      stop = ::Channel(Nil).new
      port = fake_amqp_server { |_sock| stop.receive? }

      callback_received = ::Channel(Exception).new(1)
      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      conn.on_disconnect do |ex|
        callback_received.send(ex)
      end
      conn.@io.as(TCPSocket).close_write
      conn.write_coalesced AMQ::Protocol::Frame::Heartbeat.new

      select
      when ex = callback_received.receive
        ex.should be_a(IO::Error)
      when timeout(2.seconds)
        fail "on_disconnect was not invoked within 2s of a failed flush"
      end
      conn.closed?.should be_true
    ensure
      stop.try &.close
    end

    it "raises ClosedException from a call whose flush fails" do
      stop = ::Channel(Nil).new
      port = fake_amqp_server { |_sock| stop.receive? }

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      conn.on_disconnect { }
      conn.@io.as(TCPSocket).close_write
      expect_raises(AMQP::Client::Connection::ClosedException, /Connection lost/) { conn.channel }
    ensure
      stop.try &.close
    end

    it "finishes a publish that the connection is closed during" do
      frames = ::Channel(Array(String)).new(1)
      port = fake_amqp_server do |sock|
        stream = AMQ::Protocol::Stream.new(sock, frame_max: 131_072_u32)
        stream.next_frame # Channel.Open
        sock.write_bytes(AMQ::Protocol::Frame::Channel::OpenOk.new(1_u16), IO::ByteFormat::NetworkEndian)
        sock.flush
        seen = [] of String
        until seen.last? == "Close"
          seen << stream.next_frame.class.name.split("::").last
        end
        frames.send seen
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      ch = conn.channel
      ch.basic_publish(ClosingBody.new(conn), 200_000, "", "q")
      select
      when seen = frames.receive
        seen.should eq %w[Publish Header BytesBody BytesBody Close]
      when timeout(2.seconds)
        fail "no Close within 2s"
      end
    end

    it "can open a channel from a confirm block called by close" do
      port = fake_amqp_server do |sock|
        stream = AMQ::Protocol::Stream.new(sock)
        stream.next_frame # Channel.Open
        sock.write_bytes(AMQ::Protocol::Frame::Channel::OpenOk.new(1_u16), IO::ByteFormat::NetworkEndian)
        sock.flush
        loop { stream.next_frame }
      rescue IO::Error
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      ch = conn.channel
      error = nil
      ch.basic_publish("", "", "q") do
        conn.channel
      rescue ex
        error = ex
      end
      conn.close(no_wait: true)
      error.should be_a(AMQP::Client::Connection::ClosedException)
    end

    it "wakes a waiting call when a confirm block raises as the connection is lost" do
      format = IO::ByteFormat::NetworkEndian
      port = fake_amqp_server do |sock|
        stream = AMQ::Protocol::Stream.new(sock)
        loop do
          case f = stream.next_frame
          when AMQ::Protocol::Frame::Channel::Open
            sock.write_bytes(AMQ::Protocol::Frame::Channel::OpenOk.new(f.channel), format)
            sock.flush
          when AMQ::Protocol::Frame::Queue::Declare
            break
          end
        end
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      publisher = conn.channel
      waiting = conn.channel
      publisher.basic_publish("", "", "q") do |ok|
        publisher.basic_publish("", "", "q") unless ok
      end
      within(2.seconds, "queue_declare") do
        expect_raises(AMQP::Client::Connection::ClosedException) { waiting.queue_declare("q") }
      end
    end

    it "stays open when the server cancels a consumer on a channel the client is closing" do
      format = IO::ByteFormat::NetworkEndian
      port = fake_amqp_server do |sock|
        stream = AMQ::Protocol::Stream.new(sock)
        loop do
          case f = stream.next_frame
          when AMQ::Protocol::Frame::Channel::Open
            sock.write_bytes(AMQ::Protocol::Frame::Channel::OpenOk.new(f.channel), format)
          when AMQ::Protocol::Frame::Channel::Close
            sock.write_bytes(AMQ::Protocol::Frame::Basic::Cancel.new(f.channel, "tag", false), format)
            sock.write_bytes(AMQ::Protocol::Frame::Channel::CloseOk.new(f.channel), format)
          end
          sock.flush
        end
      rescue IO::Error
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      within(2.seconds, "close") { conn.channel.close }
      within(2.seconds, "channel") { conn.channel }
      conn.closed?.should be_false
    end

    it "returns from a close called in on_close" do
      registered = ::Channel(Nil).new
      reply = ::Channel(AMQ::Protocol::Frame).new(1)
      port = fake_amqp_server do |sock|
        registered.receive
        sock.write_bytes(AMQ::Protocol::Frame::Connection::Close.new(320_u16, "CONNECTION_FORCED", 0_u16, 0_u16), IO::ByteFormat::NetworkEndian)
        sock.flush
        AMQ::Protocol::Stream.new(sock).next_frame { |f| reply.send f }
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      returned = ::Channel(Nil).new(1)
      conn.on_close do |_, _|
        conn.close
        returned.send nil
      end
      registered.send nil
      within(2.seconds, "close") { returned.receive }
      within(2.seconds, "the reply") { reply.receive.should be_a(AMQ::Protocol::Frame::Connection::CloseOk) }
    end

    it "raises ClosedException from a publish whose write fails" do
      port = fake_amqp_server do |sock|
        stream = AMQ::Protocol::Stream.new(sock)
        stream.next_frame # Channel.Open
        sock.write_bytes(AMQ::Protocol::Frame::Channel::OpenOk.new(1_u16), IO::ByteFormat::NetworkEndian)
        sock.flush
        sleep
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      ch = conn.channel
      # Writes fail from here on, while the read loop still waits for the server
      conn.@socket.try &.close_write
      # Larger than the write buffer, so it is written before the flush
      expect_raises(AMQP::Client::Connection::ClosedException, "Connection lost") do
        ch.basic_publish(Bytes.new(100_000), "", "q")
      end
      conn.closed?.should be_true
    end

    it "doesn't raise from close when the Close frame can't be written" do
      port = fake_amqp_server { |_sock| sleep }
      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      conn.@socket.try do |socket|
        # Unbuffered, so the frame fails when written rather than when flushed
        socket.sync = true
        socket.close_write
      end
      conn.close
      conn.closed?.should be_true
    end

    it "replies CloseOk when the server closes the connection" do
      reply = ::Channel(AMQ::Protocol::Frame).new(1)
      port = fake_amqp_server do |sock|
        sock.write_bytes(AMQ::Protocol::Frame::Connection::Close.new(320_u16, "CONNECTION_FORCED", 0_u16, 0_u16), IO::ByteFormat::NetworkEndian)
        sock.flush
        AMQ::Protocol::Stream.new(sock).next_frame { |f| reply.send f }
      end

      AMQP::Client.new(host: "127.0.0.1", port: port).connect
      select
      when f = reply.receive
        f.should be_a(AMQ::Protocol::Frame::Connection::CloseOk)
      when timeout(2.seconds)
        fail "no CloseOk within 2s of the server's Close"
      end
    end

    it "logs at error when no on_disconnect callback is registered" do
      done = ::Channel(Nil).new
      port = fake_amqp_server_that_closes(done)

      backend = ::Log::MemoryBackend.new
      Log.builder.bind "amqp.client.connection", :debug, backend

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      done.receive

      30.times do
        break if conn.closed?
        sleep 50.milliseconds
      end
      conn.closed?.should be_true

      entry = backend.entries.find(&.message.includes?("connection closed unexpectedly"))
      entry.should_not be_nil
      entry.try(&.severity).should eq ::Log::Severity::Error
    end

    it "raises on a write after the connection is lost" do
      done = ::Channel(Nil).new
      port = fake_amqp_server_that_closes(done)

      disconnected = ::Channel(Nil).new(1)
      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      conn.on_disconnect { disconnected.send nil }
      done.receive
      select
      when disconnected.receive
      when timeout(2.seconds)
        fail "on_disconnect was not invoked within 2s of peer disconnect"
      end

      expect_raises(AMQP::Client::Connection::ClosedException, "Connection lost") do
        conn.write AMQ::Protocol::Frame::Heartbeat.new
      end
    end

    it "raises from a call waiting for its reply when the connection is lost" do
      port = fake_amqp_server do |sock|
        AMQ::Protocol::Stream.new(sock).next_frame { |_f| } # Channel.Open
        sock.write_bytes(AMQ::Protocol::Frame::Channel::OpenOk.new(1_u16), IO::ByteFormat::NetworkEndian)
        sock.flush
        AMQ::Protocol::Stream.new(sock).next_frame { |_f| } # Queue.Declare
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      conn.on_disconnect { }
      ch = conn.channel

      expect_raises(AMQP::Client::Connection::ClosedException, "Connection lost") do
        ch.queue_declare("q")
      end
    end

    it "raises from update_secret when the connection is lost" do
      port = fake_amqp_server do |sock|
        AMQ::Protocol::Stream.new(sock).next_frame { |_f| } # Connection.UpdateSecret
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      conn.on_disconnect { }

      expect_raises(AMQP::Client::Connection::ClosedException, "Connection lost") do
        conn.update_secret("secret", "reason")
      end
    end
  end

  describe "closed by the client" do
    it "raises from calls on the connection's channels" do
      with_connection do |c|
        ch = c.channel
        c.close
        expect_raises(AMQP::Client::Connection::ClosedException, "Connection closed by client") do
          ch.basic_publish "", "", "q"
        end
      end
    end

    it "raises from calls on the channel" do
      with_connection do |c|
        ch = c.channel
        ch.close
        expect_raises(AMQP::Client::Channel::ClosedException, "Channel closed by client") do
          ch.basic_publish "", "", "q"
        end
      end
    end

    it "raises from a call waiting for its reply" do
      with_connection do |c|
        ch = c.channel
        result = ::Channel(Exception?).new(1)
        spawn do
          ch.queue_declare("", durable: false, exclusive: true)
          result.send nil
        rescue ex
          result.send ex
        end
        Fiber.yield
        c.close(no_wait: true)
        select
        when ex = result.receive
          ex.should be_a AMQP::Client::Connection::ClosedException
        when timeout(1.second)
          fail "queue_declare didn't return"
        end
      end
    end

    it "doesn't call on_disconnect after close without waiting" do
      with_connection do |c|
        disconnected = ::Channel(Exception).new(1)
        c.on_disconnect { |ex| disconnected.send ex }
        c.close(no_wait: true)
        select
        when ex = disconnected.receive
          fail "on_disconnect called: #{ex.message}"
        when timeout(200.milliseconds)
        end
      end
    end

    it "keeps the socket open for a close in progress when called again" do
      with_connection do |c|
        disconnected = ::Channel(Exception).new(1)
        c.on_disconnect { |ex| disconnected.send ex }
        first = ::Channel(Nil).new(1)
        spawn do
          c.close
          first.send nil
        end
        Fiber.yield
        c.close
        within(5.seconds, "the first close") { first.receive }
        select
        when ex = disconnected.receive
          fail "on_disconnect called: #{ex.message}"
        when timeout(100.milliseconds)
        end
      end
    end

    it "raises from wait_for_confirms with publishes still unconfirmed" do
      with_connection do |c|
        ch = c.channel
        ch.confirm_select
        q = ch.queue("", durable: false, exclusive: true)
        100.times { q.publish "" }
        c.close(no_wait: true)
        expect_raises(AMQP::Client::Connection::ClosedException) { ch.wait_for_confirms }
      end
    end

    it "returns from close when deliveries arrive for a consumer that acks" do
      format = IO::ByteFormat::NetworkEndian
      port = fake_amqp_server do |sock|
        stream = AMQ::Protocol::Stream.new(sock)
        loop do
          case f = stream.next_frame
          when AMQ::Protocol::Frame::Channel::Open
            sock.write_bytes(AMQ::Protocol::Frame::Channel::OpenOk.new(f.channel), format)
          when AMQ::Protocol::Frame::Basic::Consume
            sock.write_bytes(AMQ::Protocol::Frame::Basic::ConsumeOk.new(f.channel, "tag"), format)
          when AMQ::Protocol::Frame::Connection::Close
            # Deliveries that were on their way when the client closed
            3_u64.times do |i|
              sock.write_bytes(AMQ::Protocol::Frame::Basic::Deliver.new(1_u16, "tag", i + 1, false, "", "q"), format)
              sock.write_bytes(AMQ::Protocol::Frame::Header.new(1_u16, 60_u16, 0_u16, 0_u64, AMQ::Protocol::Properties.new), format)
            end
            sock.write_bytes(AMQ::Protocol::Frame::Connection::CloseOk.new, format)
          end
          sock.flush
        end
      rescue IO::Error
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      conn.channel.basic_consume("q", no_ack: false, &.ack)
      within(2.seconds, "close") { conn.close }
    end

    it "returns true from wait_for_confirms when every publish was confirmed before the close" do
      with_connection do |c|
        ch = c.channel
        ch.confirm_select
        q = ch.queue("", durable: false, exclusive: true)
        q.publish ""
        ch.wait_for_confirms.should be_true
        c.close
        ch.wait_for_confirms.should be_true
      end
    end

    it "raises from a wait_for_confirms that is waiting" do
      port = fake_amqp_server do |sock|
        loop do
          AMQ::Protocol::Stream.new(sock).next_frame do |f|
            reply = case f
                    when AMQ::Protocol::Frame::Channel::Open   then AMQ::Protocol::Frame::Channel::OpenOk.new(f.channel)
                    when AMQ::Protocol::Frame::Confirm::Select then AMQ::Protocol::Frame::Confirm::SelectOk.new(f.channel)
                    end
            if reply
              sock.write_bytes reply, IO::ByteFormat::NetworkEndian
              sock.flush
            end
          end
        end
      rescue IO::Error
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
      ch = conn.channel
      ch.confirm_select
      ch.basic_publish "", "", "q"
      result = ::Channel(Exception?).new(1)
      spawn do
        ch.wait_for_confirms
        result.send nil
      rescue ex
        result.send ex
      end
      Fiber.yield
      conn.close(no_wait: true)
      within(5.seconds, "wait_for_confirms") do
        result.receive.should be_a AMQP::Client::Connection::ClosedException
      end
    end

    it "raises from transaction what the block raised" do
      with_channel do |ch|
        expect_raises(Exception, "boom") do
          ch.transaction do
            ch.close
            raise "boom"
          end
        end
      end
    end
  end

  it "raises the server's reason from a channel close that crossed the server's" do
    with_channel do |ch|
      ch.basic_publish "", "no-such-exchange"
      expect_raises(AMQP::Client::Channel::ClosedException, /NOT_FOUND/) { ch.close }
    end
  end

  it "keeps a channel's id until the CloseOk for a close that crossed the server's" do
    format = IO::ByteFormat::NetworkEndian
    port = fake_amqp_server do |sock|
      stream = AMQ::Protocol::Stream.new(sock)
      loop do
        case f = stream.next_frame
        when AMQ::Protocol::Frame::Channel::Open
          sock.write_bytes(AMQ::Protocol::Frame::Channel::OpenOk.new(f.channel), format)
        when AMQ::Protocol::Frame::Basic::Publish
          sock.write_bytes(AMQ::Protocol::Frame::Channel::Close.new(f.channel, 404_u16, "NOT_FOUND", 60_u16, 40_u16), format)
        when AMQ::Protocol::Frame::Channel::Close
          # Time for the client to open a channel before this CloseOk
          sleep 50.milliseconds
          sock.write_bytes(AMQ::Protocol::Frame::Channel::CloseOk.new(f.channel), format)
        end
        sock.flush
      end
    rescue IO::Error
    end

    conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
    ch = conn.channel
    ch.basic_publish "", "no-such-exchange"
    expect_raises(AMQP::Client::Channel::ClosedException, /NOT_FOUND/) { ch.close }
    within(2.seconds, "channel") { conn.channel.id.should eq ch.id }
  end

  describe "heartbeats" do
    it "sends a heartbeat when no other frame was written" do
      got_heartbeat = ::Channel(Bool).new(1)
      release = ::Channel(Nil).new(1)
      port = fake_amqp_server do |sock|
        sock.read_timeout = 5.seconds
        AMQ::Protocol::Stream.new(sock).next_frame do |f|
          got_heartbeat.send f.is_a?(AMQ::Protocol::Frame::Heartbeat)
        end
        release.receive
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port, heartbeat: 1_u16).connect
      begin
        select
        when heartbeat = got_heartbeat.receive
          heartbeat.should be_true
        when timeout(2.seconds)
          fail "The client did not send a heartbeat within 2s"
        end
      ensure
        conn.close(no_wait: true)
        release.send nil
      end
    end

    it "closes the connection when the server sends nothing for 2 x heartbeat" do
      release = ::Channel(Nil).new(1)
      port = fake_amqp_server { |_sock| release.receive }

      disconnected = ::Channel(Exception).new(1)
      conn = AMQP::Client.new(host: "127.0.0.1", port: port, heartbeat: 1_u16).connect
      conn.on_disconnect { |ex| disconnected.send ex }
      begin
        select
        when ex = disconnected.receive
          ex.should be_a(IO::TimeoutError)
        when timeout(4.seconds)
          fail "on_disconnect was not invoked within 4s of a silent server"
        end
        conn.closed?.should be_true
      ensure
        release.send nil
      end
    end

    it "makes a publish blocked on a full send buffer raise when the server goes silent" do
      release = ::Channel(Nil).new(1)
      port = fake_amqp_server do |sock|
        format = IO::ByteFormat::NetworkEndian
        AMQ::Protocol::Stream.new(sock).next_frame { |_f| } # Channel.Open
        sock.write_bytes(AMQ::Protocol::Frame::Channel::OpenOk.new(1_u16), format)
        sock.flush
        release.receive # stop reading so the client's send buffer fills up
      end

      conn = AMQP::Client.new(host: "127.0.0.1", port: port, heartbeat: 1_u16).connect
      conn.on_disconnect { |_ex| }
      ch = conn.channel
      publish_error = ::Channel(Exception).new(1)
      spawn do
        body = Bytes.new(1_000)
        loop { ch.basic_publish(body, "", "q") }
      rescue ex
        publish_error.send ex
      end
      begin
        select
        when ex = publish_error.receive
          # write raises the flush error unwrapped
          ex.should be_a(IO::Error | AMQP::Client::Error)
        when timeout(5.seconds)
          fail "basic_publish was still blocked 5s after the server went silent"
        end
      ensure
        release.send nil
      end
    end

    it "makes a blocked publish raise when a WebSocket peer goes silent" do
      switch = ProxySwitch.new
      port = freezable_proxy(15_672, switch)
      client = AMQP::Client.new(host: "127.0.0.1", port: port, websocket: true, heartbeat: 1_u16)
      conn = client.connect
      conn.on_disconnect { |_ex| }
      ch = conn.channel
      switch.frozen = true
      publish_error = ::Channel(Exception).new(1)
      spawn do
        body = Bytes.new(1_000)
        loop { ch.basic_publish(body, "", "q") }
      rescue ex
        publish_error.send ex
      end
      select
      when publish_error.receive
        30.times do
          break if ch.closed?
          sleep 50.milliseconds
        end
        ch.closed?.should be_true
      when timeout(5.seconds)
        fail "basic_publish was still blocked 5s after the WebSocket peer went silent"
      end
    ensure
      switch.try &.frozen = false
    end

    it "calls on_disconnect when a write fails on a WebSocket whose peer is silent" do
      switch = ProxySwitch.new
      port = freezable_proxy(15_672, switch)
      conn = AMQP::Client.new(host: "127.0.0.1", port: port, websocket: true).connect
      disconnected = ::Channel(Exception).new(1)
      conn.on_disconnect { |ex| disconnected.send ex }
      ch = conn.channel
      switch.frozen = true
      # Writes fail from here on, while the read loop still waits for the server
      conn.@socket.try &.close_write
      expect_raises(AMQP::Client::Connection::ClosedException, "Connection lost") do
        ch.queue_declare("q")
      end
      within(2.seconds, "on_disconnect") { disconnected.receive }
    ensure
      switch.try &.frozen = false
    end

    it "brackets an IPv6 host in the WebSocket Host header" do
      server = begin
        TCPServer.new("::1", 0)
      rescue Socket::Error
        pending! "IPv6 loopback is not available"
      end
      host_header = ::Channel(String?).new(1)
      spawn do
        if sock = server.accept?
          request = HTTP::Request.from_io(sock)
          host_header.send request.as?(HTTP::Request).try(&.headers["Host"]?)
          sock.print "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"
          sock.close
        end
      end
      port = server.local_address.port
      expect_raises(AMQP::Client::Error::NetworkError) do
        AMQP::Client.new(host: "::1", port: port, websocket: true).connect
      end
      host_header.receive.should eq "[::1]:#{port}"
    ensure
      server.try &.close
    end

    it "sends heartbeats while transaction publishes stay in the write buffer" do
      with_channel(heartbeat: 1_u16) do |ch|
        ch.tx_select
        q = ch.queue
        32.times do
          q.publish "x"
          sleep 250.milliseconds
        end
        ch.closed?.should be_false
        ch.tx_commit
      end
    end

    it "keeps an idle connection to the broker open" do
      with_channel(heartbeat: 1_u16) do |ch|
        sleep 3.seconds
        ch.closed?.should be_false
        q = ch.queue
        q.publish "hello"
        q.get(no_ack: true).try(&.body_io.to_s).should eq "hello"
      end
    end
  end
end
