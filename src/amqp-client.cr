require "amq-protocol"
require "uri"
require "socket"
require "openssl"
require "log"
require "base64"
require "http/client"
require "./amqp-client/*"

class AMQP::Client
  private Log         = ::Log.for(self)
  private WS_SCHEMES  = {"ws", "wss", "http", "https"}
  private TLS_SCHEMES = {"amqps", "wss", "https"}
  private SCHEME_PORT = {"amqp" => 5672, "amqps" => 5671, "ws" => 80, "wss" => 443, "http" => 80, "https" => 443}
  # :nodoc:
  AMQP_URL = ENV["AMQP_URL"]?.try { |u| URI.parse(u) }
  # :nodoc:
  AMQP_TLS = TLS_SCHEMES.includes?(AMQP_URL.try(&.scheme)) || false
  # :nodoc:
  AMQP_WS = WS_SCHEMES.includes?(AMQP_URL.try(&.scheme)) || false
  # :nodoc:
  AMQP_HOST = AMQP_URL.try(&.hostname) || "localhost"
  # :nodoc:
  AMQP_PORT = AMQP_URL.try(&.port) || (AMQP_WS ? (AMQP_TLS ? 443 : 80) : (AMQP_TLS ? 5671 : 5672))
  # :nodoc:
  AMQP_USER = AMQP_URL.try(&.user) || "guest"
  # :nodoc:
  AMQP_PASS = AMQP_URL.try(&.password) || "guest"
  # :nodoc:
  AMQP_VHOST = AMQP_URL.try { |u| URI.decode_www_form(u.path[1..-1]) if u.path.bytesize > 1 } || "/"
  # :nodoc:
  AMQP_AUTH_MECHANISM = AMQP_URL.try(&.query_params["auth_mechanism"]?) || "PLAIN"

  alias TLSContext = (OpenSSL::SSL::Context::Client | Bool)?

  def self.start(url : String | URI, & : AMQP::Client::Connection -> _)
    conn = new(url).connect
    yield conn
  ensure
    conn.try &.close
  end

  def self.start(host = AMQP_HOST, port = AMQP_PORT, vhost = AMQP_VHOST,
                 user = AMQP_USER, password = AMQP_PASS, tls : TLSContext = AMQP_TLS, websocket = AMQP_WS,
                 channel_max = 1024_u16, frame_max = 131_072_u32, heartbeat = 0_u16,
                 verify_mode = OpenSSL::SSL::VerifyMode::PEER, name = nil, connection_information = ConnectionInformation.new,
                 auth_mechanism = AMQP_AUTH_MECHANISM, & : AMQP::Client::Connection -> _)
    conn = new(host, port, vhost, user, password, tls, websocket, channel_max, frame_max, heartbeat, verify_mode, name, connection_information, auth_mechanism: auth_mechanism).connect
    yield conn
  ensure
    conn.try &.close
  end

  def self.new(url : String)
    uri = URI.parse(url)
    new(uri)
  end

  def self.new(uri : URI) # ameba:disable Metrics/CyclomaticComplexity
    tls = TLS_SCHEMES.includes? uri.scheme
    websocket = WS_SCHEMES.includes? uri.scheme
    host = uri.hostname.to_s.empty? ? "localhost" : uri.hostname.to_s
    port = uri.port || SCHEME_PORT[uri.scheme || "amqp"]
    vhost = uri.path.bytesize > 1 ? URI.decode_www_form(uri.path[1..-1]) : "/"
    user = uri.user || "guest"
    password = uri.password || "guest"
    Log.debug { "Opening connection to #{host} with arguments #{uri.query_params}" }
    heartbeat = 0_u16
    frame_max = 131_072_u32
    channel_max = 1024_u16
    verify_mode = OpenSSL::SSL::VerifyMode::PEER
    name = File.basename(PROGRAM_NAME)
    auth_mechanism = "PLAIN"
    buffer_size = 16_384
    tcp = TCPConfig.new
    connection_information = ConnectionInformation.new
    tls_ctx = OpenSSL::SSL::Context::Client.new if tls
    uri.query_params.each do |key, value|
      case key
      when "name"             then name = URI.decode_www_form(value)
      when "auth_mechanism"   then auth_mechanism = value
      when "heartbeat"        then heartbeat = value.to_u16
      when "frame_max"        then frame_max = value.to_u32
      when "channel_max"      then channel_max = value.to_u16
      when "buffer_size"      then buffer_size = value.to_i
      when "tcp_nodelay"      then tcp.nodelay = !value.matches?(/^(false|0|no|off)$/i)
      when "recv_buffer_size" then tcp.recv_buffer_size = value.to_i
      when "send_buffer_size" then tcp.send_buffer_size = value.to_i
      when "product"          then connection_information.product = value
      when "platform"         then connection_information.platform = value
      when "product_version"  then connection_information.product_version = value
      when "platform_version" then connection_information.platform_version = value
      when "tcp_keepalive"
        ka = value.split(':', 3).map &.to_i
        tcp.keepalive_idle, tcp.keepalive_interval, tcp.keepalive_count = ka
      when "verify"     then OpenSSL::SSL::VerifyMode.parse?(value).try { |mode| tls_ctx.try &.verify_mode = mode }
      when "cacertfile" then tls_ctx.try &.ca_certificates_path = value
      when "certfile"   then tls_ctx.try &.certificate_chain = value
      when "keyfile"    then tls_ctx.try &.private_key = value
      else                   raise ArgumentError.new("Unrecognised parameter: #{key}")
      end
    end
    new(host, port, vhost, user, password, tls_ctx, websocket,
      channel_max, frame_max, heartbeat, verify_mode, name,
      connection_information, tcp, buffer_size, auth_mechanism)
  end

  property host, port, vhost, user, websocket, tcp, buffer_size

  # Time limit for each step of `#connect` before the AMQP handshake:
  # the TCP connect, the TLS handshake and the WebSocket upgrade
  property connect_timeout : Time::Span = 60.seconds
  property tls : OpenSSL::SSL::Context::Client?

  getter auth_mechanism : String

  # Normalize the authentication mechanism to its canonical uppercase form
  def auth_mechanism=(auth_mechanism : String)
    @auth_mechanism = auth_mechanism.upcase
  end

  # record Tune, channel_max = 1024u16, frame_max = 131_072u32, heartbeat = 0u16
  record TCPConfig, nodelay = true, keepalive_idle = 60, keepalive_interval = 10, keepalive_count = 3, send_buffer_size : Int32? = nil, recv_buffer_size : Int32? = nil do
    property nodelay, keepalive_idle, keepalive_interval, keepalive_count, send_buffer_size, recv_buffer_size
  end

  record ConnectionInformation, product : String? = "amqp-client.cr", product_version : String? = nil, platform : String? = "Crystal", platform_version : String? = nil, name : String? = nil do
    property product, product_version, platform, platform_version, name
  end

  def initialize(@host = AMQP_HOST, @port = AMQP_PORT, @vhost = AMQP_VHOST, @user = AMQP_USER, @password = AMQP_PASS,
                 tls : TLSContext = AMQP_TLS, @websocket = AMQP_WS, @channel_max = 1024_u16, @frame_max = 131_072_u32, @heartbeat = 0_u16,
                 verify_mode = OpenSSL::SSL::VerifyMode::PEER, @name : String? = File.basename(PROGRAM_NAME),
                 @connection_information = ConnectionInformation.new("amqp-client.cr", AMQP::Client::VERSION, "Crystal", Crystal::VERSION, File.basename(PROGRAM_NAME)),
                 @tcp = TCPConfig.new, @buffer_size = 16_384, auth_mechanism = AMQP_AUTH_MECHANISM)
    @auth_mechanism = auth_mechanism.upcase
    if tls.is_a? OpenSSL::SSL::Context::Client
      @tls = tls
    elsif tls == true
      @tls = OpenSSL::SSL::Context::Client.new.tap(&.verify_mode = verify_mode)
    end
  end

  # Supported SASL authentication mechanisms
  SUPPORTED_AUTH_MECHANISMS = {"PLAIN", "EXTERNAL"}

  # Establish a connection
  def connect : Connection
    unless SUPPORTED_AUTH_MECHANISMS.includes? @auth_mechanism
      raise Error.new("Unsupported authentication mechanism: #{@auth_mechanism.inspect}")
    end
    if @host.starts_with? '/'
      socket = connect_unix
      Connection.start(socket, @user, @password, @vhost, @channel_max, @frame_max, @heartbeat, @connection_information, @name, @auth_mechanism)
    elsif @websocket
      tcp_socket = connect_tcp
      io = WebSocketIO.new(connect_websocket(tcp_socket))
      Connection.start(io, @user, @password, @vhost, @channel_max, @frame_max, @heartbeat, @connection_information, @name, @auth_mechanism, tcp_socket)
    elsif ctx = @tls.as? OpenSSL::SSL::Context::Client
      tcp_socket = connect_tcp
      socket = with_handshake_timeout(tcp_socket) { connect_tls(tcp_socket, ctx) }
      Connection.start(socket, @user, @password, @vhost, @channel_max, @frame_max, @heartbeat, @connection_information, @name, @auth_mechanism, tcp_socket)
    else
      socket = connect_tcp
      Connection.start(socket, @user, @password, @vhost, @channel_max, @frame_max, @heartbeat, @connection_information, @name, @auth_mechanism)
    end
  rescue ex
    case ex
    when Connection::ClosedException
      # augment the exception with connection details
      raise Connection::ClosedException.new(ex.message, @host, @user, @vhost)
    when Error
      raise ex
    when Socket::Error, IO::Error, OpenSSL::Error
      # Wrap network/IO/SSL errors with connection context
      raise Error::NetworkError.new(ex.message || "Network error", @host, @port, ex)
    else
      raise Error.new(ex.message || "Unknown error", cause: ex)
    end
  end

  private def connect_tcp
    socket = TCPSocket.new(@host, @port, connect_timeout: @connect_timeout)
    socket.keepalive = true if @tcp.keepalive_idle.positive?
    socket.tcp_keepalive_idle = @tcp.keepalive_idle if @tcp.keepalive_idle.positive?
    socket.tcp_keepalive_count = @tcp.keepalive_count if @tcp.keepalive_count.positive?
    socket.tcp_keepalive_interval = @tcp.keepalive_interval if @tcp.keepalive_interval.positive?
    socket.tcp_nodelay = @tcp.nodelay
    @tcp.recv_buffer_size.try { |v| socket.recv_buffer_size = v }
    @tcp.send_buffer_size.try { |v| socket.send_buffer_size = v }
    set_socket_buffers(socket)
    socket
  end

  private def connect_tls(socket, context)
    OpenSSL::SSL::Socket::Client.new(socket, context, sync_close: true, hostname: @host).tap do |tls_socket|
      set_socket_buffers(tls_socket)
    end
  rescue ex
    # OpenSSL::SSL::Socket::Client.new does not close the socket if the handshake fails
    socket.close rescue nil
    raise ex
  end

  # Does the TLS handshake and the WebSocket upgrade on *tcp_socket*, so that
  # the TCP settings and `connect_timeout` apply to WebSocket connections too
  private def connect_websocket(tcp_socket : TCPSocket) : ::HTTP::WebSocket
    with_handshake_timeout(tcp_socket) do
      socket = (ctx = @tls) ? connect_tls(tcp_socket, ctx) : tcp_socket
      begin
        upgrade_to_websocket(socket)
      rescue ex
        socket.close rescue nil
        raise ex
      end
    end
  end

  private def upgrade_to_websocket(socket : IO) : ::HTTP::WebSocket
    key = Base64.strict_encode(Random::Secure.random_bytes(16))
    host = @host.includes?(':') ? "[#{@host}]" : @host
    headers = ::HTTP::Headers{
      "Host"                   => "#{host}:#{@port}",
      "Connection"             => "Upgrade",
      "Upgrade"                => "websocket",
      "Sec-WebSocket-Version"  => ::HTTP::WebSocket::Protocol::VERSION,
      "Sec-WebSocket-Key"      => key,
      "Sec-WebSocket-Protocol" => "amqp",
    }
    ::HTTP::Request.new("GET", "/", headers).to_io(socket)
    socket.flush
    response = ::HTTP::Client::Response.from_io(socket, ignore_body: true)
    unless response.status.switching_protocols?
      raise Socket::Error.new("Handshake got denied. Status code was #{response.status.code}.")
    end
    unless response.headers["Sec-WebSocket-Accept"]? == ::HTTP::WebSocket::Protocol.key_challenge(key)
      raise Socket::Error.new("Handshake got denied. Server did not verify WebSocket challenge.")
    end
    ::HTTP::WebSocket.new(::HTTP::WebSocket::Protocol.new(socket, masked: true))
  end

  # Bounds a handshake that reads from *socket*. The read timeout is removed
  # afterwards, as `Connection` and `HTTP::WebSocket#run` read the same socket.
  private def with_handshake_timeout(socket : TCPSocket, &)
    socket.read_timeout = @connect_timeout
    yield
  ensure
    socket.read_timeout = nil
  end

  private def connect_unix
    UNIXSocket.new(@host).tap do |socket|
      set_socket_buffers(socket)
    end
  end

  private def set_socket_buffers(socket)
    if @buffer_size.positive?
      socket.buffer_size = @buffer_size
      socket.sync = false
      socket.read_buffering = true
    else
      socket.sync = true
      socket.read_buffering = false
    end
  end

  # :nodoc:
  alias Frame = AMQ::Protocol::Frame
  # :nodoc:
  alias Arguments = AMQ::Protocol::Table
  # :nodoc:
  alias Properties = AMQ::Protocol::Properties
end
