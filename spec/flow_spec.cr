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
  AMQ::Protocol::Stream.new(sock).next_frame { |f| frame = f }
  frame || raise "no frame"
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
end
