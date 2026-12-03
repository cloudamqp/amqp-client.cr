require "./spec_helper"

private alias F = AMQ::Protocol::Frame

# A server that completes the handshake, accepts one channel and then
# yields the socket, so the spec can send flow/close frames itself.
private def fake_amqp_server_with_channel(&after_open : TCPSocket -> Nil) : Int32
  server = TCPServer.new("127.0.0.1", 0)
  port = server.local_address.port

  spawn(name: "fake-amqp-server") do
    sock = server.accept
    sock.read_fully(Bytes.new(8))
    send_frame sock, F::Connection::Start.new
    next_frame sock # StartOk
    send_frame sock, F::Connection::Tune.new
    next_frame sock # TuneOk
    next_frame sock # Open
    send_frame sock, F::Connection::OpenOk.new
    next_frame(sock).should be_a(F::Channel::Open)
    send_frame sock, F::Channel::OpenOk.new(1_u16)
    after_open.call(sock)
  rescue IO::Error
  ensure
    sock.try &.close
    server.close
  end

  port
end

private def send_frame(sock, frame)
  sock.write_bytes(frame, IO::ByteFormat::NetworkEndian)
  sock.flush
end

private def next_frame(sock) : F
  frame = nil
  AMQ::Protocol::Stream.new(sock).next_frame do |f|
    f.body.skip(f.body_size) if f.is_a?(F::Body) # or the next read starts mid-frame
    frame = f
  end
  frame || raise "no frame"
end

# Reads frames until the connection closes, sending each to *frames* and
# answering the client's Channel.Close and Connection.Close with CloseOk
private def serve_frames(sock, frames : ::Channel(F))
  loop do
    f = next_frame(sock)
    frames.send f
    case f
    when F::Channel::Close
      send_frame sock, F::Channel::CloseOk.new(f.channel)
    when F::Connection::Close
      send_frame sock, F::Connection::CloseOk.new
      return
    end
  end
end

# Drains *frames* until it is closed or quiet for 500ms
private def received_frames(frames : ::Channel(F)) : Array(F)
  received = Array(F).new
  loop do
    select
    when f = frames.receive?
      break unless f
      received << f
    when timeout(500.milliseconds)
      break
    end
  end
  received
end

# Publishes on a fiber of its own, sending nil or the exception to *result*
private def spawn_publish(ch, result : ::Channel(Exception?))
  spawn do
    ch.basic_publish "x", "", "q"
    result.send nil
  rescue ex
    result.send ex
  end
end

describe "channel.flow from the server" do
  it "pauses basic_publish until flow is resumed" do
    paused = ::Channel(Nil).new
    resume = ::Channel(Nil).new
    received = ::Channel(F).new(1)
    port = fake_amqp_server_with_channel do |sock|
      send_frame sock, F::Channel::Flow.new(1_u16, false)
      next_frame(sock).as(F::Channel::FlowOk).active.should be_false
      paused.send nil
      resume.receive
      send_frame sock, F::Channel::Flow.new(1_u16, true)
      next_frame(sock).as(F::Channel::FlowOk).active.should be_true
      received.send next_frame(sock)
      sock.skip_to_end rescue nil
    end

    conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
    ch = conn.channel
    paused.receive
    result = ::Channel(Exception?).new(1)
    spawn_publish(ch, result)
    select
    when result.receive
      fail "basic_publish returned while flow was paused"
    when timeout(200.milliseconds)
    end
    resume.send nil
    select
    when ex = result.receive
      ex.should be_nil
    when timeout(2.seconds)
      fail "basic_publish didn't return within 2s of flow being resumed"
    end
    select
    when f = received.receive
      f.should be_a(F::Basic::Publish)
    when timeout(2.seconds)
      fail "the server got no publish within 2s"
    end
  ensure
    conn.try &.close(no_wait: true)
  end

  it "raises in a paused basic_publish when the server closes the connection" do
    paused = ::Channel(Nil).new
    close = ::Channel(Nil).new
    port = fake_amqp_server_with_channel do |sock|
      send_frame sock, F::Channel::Flow.new(1_u16, false)
      next_frame(sock).should be_a(F::Channel::FlowOk)
      paused.send nil
      close.receive
      send_frame sock, F::Connection::Close.new(320_u16, "CONNECTION_FORCED", 0_u16, 0_u16)
      next_frame(sock) # CloseOk
    end

    conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
    conn.on_close { }
    ch = conn.channel
    paused.receive
    result = ::Channel(Exception?).new(1)
    spawn_publish(ch, result)
    sleep 50.milliseconds
    close.send nil
    select
    when ex = result.receive
      ex.should be_a(AMQP::Client::Connection::ClosedException)
    when timeout(2.seconds)
      fail "paused basic_publish didn't raise within 2s of the connection closing"
    end
  end

  it "raises in a paused basic_publish when the server closes the channel" do
    paused = ::Channel(Nil).new
    close = ::Channel(Nil).new
    port = fake_amqp_server_with_channel do |sock|
      send_frame sock, F::Channel::Flow.new(1_u16, false)
      next_frame(sock).should be_a(F::Channel::FlowOk)
      paused.send nil
      close.receive
      send_frame sock, F::Channel::Close.new(1_u16, 406_u16, "PRECONDITION_FAILED", 0_u16, 0_u16)
      next_frame(sock) # CloseOk
      sock.skip_to_end rescue nil
    end

    conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
    ch = conn.channel
    ch.on_close { }
    paused.receive
    result = ::Channel(Exception?).new(1)
    spawn_publish(ch, result)
    sleep 50.milliseconds
    close.send nil
    select
    when ex = result.receive
      ex.should be_a(AMQP::Client::Channel::ClosedException)
    when timeout(2.seconds)
      fail "paused basic_publish didn't raise within 2s of the channel closing"
    end
  ensure
    conn.try &.close(no_wait: true)
  end

  it "raises in a paused basic_publish when the client closes the channel" do
    paused = ::Channel(Nil).new
    frames = ::Channel(F).new(16)
    port = fake_amqp_server_with_channel do |sock|
      send_frame sock, F::Channel::Flow.new(1_u16, false)
      next_frame(sock).should be_a(F::Channel::FlowOk)
      paused.send nil
      serve_frames(sock, frames)
    end

    conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
    ch = conn.channel
    paused.receive
    result = ::Channel(Exception?).new(1)
    spawn_publish(ch, result)
    sleep 50.milliseconds
    ch.close
    select
    when ex = result.receive
      ex.should be_a(AMQP::Client::Channel::ClosedException)
    when timeout(2.seconds)
      fail "paused basic_publish didn't raise within 2s of the channel closing"
    end
    conn.close
    received_frames(frames).select(F::Basic::Publish).should be_empty
  ensure
    conn.try &.close(no_wait: true)
  end

  it "raises in a paused basic_publish when the client closes the connection" do
    paused = ::Channel(Nil).new
    frames = ::Channel(F).new(16)
    port = fake_amqp_server_with_channel do |sock|
      send_frame sock, F::Channel::Flow.new(1_u16, false)
      next_frame(sock).should be_a(F::Channel::FlowOk)
      paused.send nil
      serve_frames(sock, frames)
    end

    conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
    ch = conn.channel
    paused.receive
    result = ::Channel(Exception?).new(1)
    spawn_publish(ch, result)
    sleep 50.milliseconds
    conn.close
    select
    when ex = result.receive
      ex.should be_a(AMQP::Client::Connection::ClosedException)
    when timeout(2.seconds)
      fail "paused basic_publish didn't raise within 2s of the connection closing"
    end
    received_frames(frames).select(F::Basic::Publish).should be_empty
  end

  it "doesn't pause a publish from a confirm callback, which runs on the read loop" do
    republished = ::Channel(Nil).new(1)
    alive = ::Channel(Nil).new(1)
    port = fake_amqp_server_with_channel do |sock|
      next_frame(sock).should be_a(F::Confirm::Select) # no_wait
      next_frame(sock).should be_a(F::Basic::Publish)
      next_frame(sock).should be_a(F::Header)
      next_frame(sock).should be_a(F::Body)
      send_frame sock, F::Channel::Flow.new(1_u16, false)
      next_frame(sock).should be_a(F::Channel::FlowOk)
      send_frame sock, F::Basic::Nack.new(1_u16, 1_u64, false, false)
      next_frame(sock).should be_a(F::Basic::Publish) # the republish
      next_frame(sock).should be_a(F::Header)
      next_frame(sock).should be_a(F::Body)
      send_frame sock, F::Channel::Flow.new(1_u16, true)
      next_frame(sock).as(F::Channel::FlowOk).active.should be_true
      alive.send nil
      sock.skip_to_end rescue nil
    end

    conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
    ch = conn.channel
    ch.basic_publish "x", "", "q" do |acked|
      unless acked
        ch.basic_publish "x", "", "q"
        republished.send nil
      end
    end
    select
    when republished.receive
    when timeout(2.seconds)
      fail "the confirm callback's publish didn't return within 2s"
    end
    select
    when alive.receive
    when timeout(2.seconds)
      fail "the read loop didn't ack Flow(true) within 2s"
    end
  ensure
    conn.try &.close(no_wait: true)
  end

  it "doesn't publish between acking Flow(false) and Flow(true)" do
    # Best effort: the race needs publishers on other threads, so it is only
    # likely to show up when built with -Dpreview_mt -Dexecution_context
    violated = Atomic(Bool).new(false)
    done = ::Channel(Nil).new
    port = fake_amqp_server_with_channel do |sock|
      30.times do
        send_frame sock, F::Channel::Flow.new(1_u16, false)
        # Publishes written before FlowOk are allowed
        until next_frame(sock).is_a?(F::Channel::FlowOk)
        end
        # While paused nothing may arrive. Peek rather than read, as a read
        # that times out mid-frame would lose our place in the stream
        sock.read_timeout = 20.milliseconds
        begin
          unless sock.peek.try &.empty?
            violated.set(true)
            break
          end
        rescue IO::TimeoutError
        end
        sock.read_timeout = nil
        send_frame sock, F::Channel::Flow.new(1_u16, true)
        until next_frame(sock).is_a?(F::Channel::FlowOk)
        end
      end
      done.send nil
      sock.skip_to_end rescue nil
    end

    conn = AMQP::Client.new(host: "127.0.0.1", port: port).connect
    conn.on_disconnect { }
    ch = conn.channel
    {% if flag?(:execution_context) %}
      publishers = Fiber::ExecutionContext::Parallel.new("publishers", 4)
    {% end %}
    4.times do
      {% if flag?(:execution_context) %}
        publishers.spawn do
          loop do
            ch.basic_publish "x", "", "q"
            # Or the flood keeps the fake server, which shares a thread with
            # the read loop, busy reading and so starves the read loop
            sleep 20.microseconds
          end
        rescue
        end
      {% else %}
        spawn do
          loop do
            ch.basic_publish "x", "", "q"
            Fiber.yield # or this fiber starves the read loop and the server
          end
        rescue
        end
      {% end %}
    end
    select
    when done.receive
    when timeout(10.seconds)
      fail "the server didn't finish within 10s"
    end
    violated.get.should be_false
  ensure
    conn.try &.close(no_wait: true)
  end
end
