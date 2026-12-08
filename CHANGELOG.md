# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `AMQP::Client#connect_timeout` (default 60 seconds) limits the TCP connect, the TLS handshake and the WebSocket upgrade
- `Connection::ClosedException#client_initiated?` and `Channel::ClosedException#client_initiated?`, true when the client closed the connection or channel itself

### Changed

- Calls on a closed connection or channel raise `Connection::ClosedException` or `Channel::ClosedException`, whoever closed it. Before, calls after a lost connection or a close by the client were silently dropped, and calls waiting for a reply could hang or raise `Error("BUG: ...")`. A blocking `basic_consume` still returns when the client closes its channel or connection
- `Connection#closed?` and `Channel#closed?` are true from the moment calls raise, so also inside `on_close` and right after a call that failed on a lost connection. Before, they turned true once the connection had been cleaned up
- Publishes, acks, nacks and rejects are flushed by a fiber per connection, so those written in a row, by one fiber or several, go to the socket in one write instead of one each. They are sent once the writing fiber yields or the write buffer fills, so close the connection before the program exits. A failed flush of them is reported through `on_disconnect`, not raised by the call that wrote the frame. Other calls flush their frame before they return, as before. [#96](https://github.com/cloudamqp/amqp-client.cr/pull/96)
- Requires amq-protocol 1.4.0, and uses its `?` getters for boolean frame fields instead of the deprecated ones

### Fixed

- `basic_consume` on a connection or channel that was already closed waited forever for a `ConsumeOk`
- `wait_for_confirms` returned `true` after a close with publishes still unconfirmed, and raised `::Channel::ClosedError` if it was waiting when the channel closed
- `on_disconnect` was called after `Connection#close(no_wait: true)`
- `Connection#close` called in an `on_close` block waited forever, and sent a `Close` instead of the `CloseOk` the server waited for
- A channel opened right after a `Channel#close` that crossed a close from the server got the id of the old channel and its `CloseOk`, so the open raised `Error::UnexpectedFrame`. `Channel#close` now waits for its `CloseOk` in that case too, and still raises the server's reason
- An ack, or another call than a publish, could be written after the `CloseOk` for a close from the server when the read loop ran on another thread, which makes the server close the connection
- `wait_for_confirms` returns false when a publish was nacked
- Crash when closing a TLS connection while other threads write to it
- `connect` no longer waits forever when the peer accepts the TCP connection but never answers the TLS handshake or the WebSocket upgrade [#90](https://github.com/cloudamqp/amqp-client.cr/issues/90)
- WebSocket connections now use the TCP settings (`TCPConfig`) and buffer size, like the other connections
- With `heartbeat` set, the client sends heartbeats when idle and closes the connection when the server sends nothing for 2 × `heartbeat` seconds. Before, a half-open connection could block a publish for about 15 minutes [#89](https://github.com/cloudamqp/amqp-client.cr/pull/89)

## [1.5.0] - 2026-11-17

### Changed

- Requires Crystal 1.19 or later, for `Sync::Exclusive`, which replaces the client's own `Sync` wrapper [#92](https://github.com/cloudamqp/amqp-client.cr/pull/92)

### Fixed

- A consumer is registered by the read loop when it reads `ConsumeOk`, so deliveries that follow it are no longer dropped (and left unacked) when the read loop runs on another thread than the fiber calling `basic_consume` [#92](https://github.com/cloudamqp/amqp-client.cr/pull/92)
- Concurrent `basic_consume` calls on a channel each get their own `ConsumeOk`, so each returns its own consumer tag and gets its own deliveries [#92](https://github.com/cloudamqp/amqp-client.cr/pull/92)
- Publisher confirms with the read loop on another thread: a confirm processed before its publish was recorded was lost, `wait_for_confirms` could miss the last confirm and wait forever, and `basic_publish_confirm` could be resumed before it went to sleep [#92](https://github.com/cloudamqp/amqp-client.cr/pull/92)
- A confirm block that publishes on the same channel no longer raises `Can't lock mutex recursively` in the read loop, as confirm blocks are now called outside of the channel's confirm lock [#92](https://github.com/cloudamqp/amqp-client.cr/pull/92)

## [1.4.0] - 2026-11-10

### Added

- `auth_mechanism` option (and `?auth_mechanism=` URI parameter) to select the SASL mechanism, supporting `PLAIN` (default) and `EXTERNAL`, e.g. for TLS client-certificate authentication [#74](https://github.com/cloudamqp/amqp-client.cr/pull/74)

### Changed

- `TCP_NODELAY` is enabled by default, removing up to ~40 ms of Nagle/delayed-ACK latency. Disable with `?tcp_nodelay=false` [#77](https://github.com/cloudamqp/amqp-client.cr/pull/77)

### Fixed

- The TCP socket is now closed when the TLS handshake fails, instead of staying open until the GC finalizes it [#87](https://github.com/cloudamqp/amqp-client.cr/pull/87)

## [1.3.4] - 2026-06-29

### Added

- `on_disconnect` callback for handling network-level disconnects [#71](https://github.com/cloudamqp/amqp-client.cr/pull/71)
- Any valid verify mode can now be set via the `verify` URI parameter, not just `verify=none`. [#72](https://github.com/cloudamqp/amqp-client.cr/pull/72)

### Changed

- The `Log.error` on unexpected disconnect is deprecated. It is kept for backwards compatibility only when no `on_disconnect` handler is set, and will be removed in the next release. Use `on_disconnect` to handle disconnects instead. [#71](https://github.com/cloudamqp/amqp-client.cr/pull/71)

## [1.3.3] - 2026-05-27

### Added

- Set Sec-WebSocket-Protocol header to 'amqp' for WebSocket connections [#68](https://github.com/cloudamqp/amqp-client.cr/pull/68)
- Allow passing NamedTuple where `Arguments` was required before [#56](https://github.com/cloudamqp/amqp-client.cr/pull/56)

### Changed

- No version restriction of amq-protocol.cr, so that users of the library can override amq-protocol with for example a branch version
- Wrap network exceptions in AMQP::Error::NetworkError [#64](https://github.com/cloudamqp/amqp-client.cr/pull/64)

## [1.3.2] - 2025-09-26

- Fixed bug in Channel#exchange_bind [#58](https://github.com/cloudamqp/amqp-client.cr/issues/58) where arguments where swapped
- Fixed channel_max negotiation logic where client would use unlimited even if the server restricted it

## [1.3.1] - 2025-04-18

### Changed

- ExecutionContext (Crystal 1.6) support, by dropping `same_thread: true` for Fibers [#57](https://github.com/cloudamqp/amqp-client.cr/pull/57)

## [1.3.0] - 2025-01-12

### Fixed

- Avoid possible deadlock when opening channels

### Changed

- channel_max = 0 == "unlimited" as per the AMQP spec

## [1.2.9] - 2025-01-11

### Fixed

- Allow `Connection` to be subclassed
- Update CI to use latest Ameba
- Fix `sleep` deprecations

## [1.2.8] - 2024-10-08

### Fixed

- Exchange unbind expects Exchange::UnbindOk. [#48](https://github.com/cloudamqp/amqp-client.cr/pull/48)

## [1.2.7] - 2024-10-02

### Changed

- Blocking consume won't log errors anymore. It's up to the caller. [#47](https://github.com/cloudamqp/amqp-client.cr/pull/47)

## [1.2.6] - 2024-08-23

### Added

- Specify cacert/cafile/keyfile via URI parameters

### Fixed

- `Channel` methods didn't raise `Connection::ClosedException` if connection had been closed by server.

## [1.2.5] - 2024-06-17

### Fixed

- Support brackets around IPv6 addresses in URLs, eg: amqp://[::1]:5672
-

## [1.2.4] - 2024-05-31

### Fixed

- When a socket was closed when consuming the consume block didn't return
- Messages larger than frame_max was split into too large frames, 8 bytes, didn't account for the frame wrapper

## [1.2.3] - 2024-04-15

### Fixed

- Update code to get rid of warnings with crystal 1.12

## [1.2.2] - 2024-03-09

### Added

- Connection#on_blocked/unblocked callbacks when when server is out of resources
- ConnectionInformation struct to the constructor for product name/version passing to the server
- Connection#update_secret for updating oauth secrets

### Changed

- The connection is not blocked when the server is out of resources, so that queues can still be purged/deleted or messages consumed to help the server. Make sure to use the new callbacks to limit your publishes though.

## [1.2.1] - 2024-01-05

### Changed

- `Channel#basic_publish` (as well as `Queue#publish`) callback now receivies a boolean if the message was Acked or Nacked by the server

### Fixed

- On channel close all outstanding publish confirm callbacks are rejected

## [1.2.0] - 2024-01-05

### Changed

- `Channel#basic_publish` (as well as `Queue#publish`) now takes a block, which will be executed when the message is confirmed
- `Channel#on_confirm(msgid)` is removed
- `Channel#wait_for_confirm(msgid)` is dropped

### Fixed

- Raise an exception if a blocked subscriber is closed by the server

## [1.1.0] - 2023-11-16

### Changed

- `basic_publish_confirm` waits for all unconfirmed messages to be confirmed.
- `wait_for_confirm(msgid)` and `on_confirm(msgid)` and deprecated in favour of new `wait_for_confirms`.

### Added

- `no_wait` support for queue declare/delete/purge.

## [1.0.12] - 2023-07-05

### Fixed

- Fix bug where reopening a channel would try to reuse the closed channel
- Specs can run against RabbitMQ
- Lint

## [1.0.11] - 2023-04-15

### Changed

- Default to amqp protocol when scheme is missing from URI

### Fixed

- Update connection tune parameters after negotiation (before eg. the frame_max wouldn't be respected if tuned to a lower value by the server)

## [1.0.10] - 2022-12-05

### Added

- Can configure multiple TCP options, both TCP and internal buffer sizes
- Streams queue example

### Changed

- Default to 60s (before 15s) read timeout during connection establishment
- Cancel consumer if callback raises unexpected exception
- Augment Connection::ClosedException with host, user and vhost
- Don't try to reject messages coming to a deleted consumer (might have been a noack consumer)

### Fixed

- Don't flush socket when publishing when in transaction mode, greatly increasing Tx publishing speed
- Removed exchange_declare's exclusive parameter
- Match parameter names for inherited methods
- Close all consumers when closing Channel to prevent blocks
- Raise an exception if trying to call wait_for_confirm on a channel that isn't in confirm mode

## [1.0.9] - 2022-03-27

### Added

- A OpenSSL::SSL::Context::Client can be passed to AMQP::Client and will be reused for multiple connection, saving considerable amount of memory

## [1.0.8] - 2022-03-24

### Added

- Make it possible to disable TCP keepalive (by setting the values to 0)

## [1.0.7] - 2022-01-31

### Fixed

- VERSION is correct (not the version of the app the lib is included in)

### Changed

- Default connection_name to PROGRAM_NAME, for easier identifitcation in the server's connection listing

## [1.0.6] - 2022-01-13

### Fixed

- Restore AMQP::Client::Message, as a abstract struct for Deliver and Get messages
- Requeue messages received for cancelled consumers

### Changed

- Make basic_cancel no_wait by default, so that consumers with prefetch 0 won't block on it.

## [1.0.5] - 2022-01-11

### Fixed

- Memory usage per connection is down 95%
- Allow custom queue properties also for temporary queues (where name is empty)

### Added

- Log warning that user should increase prefetch limit, when the read loop have to wait to deliver messages to worker(s)
- Queue#unsubscribe now supports the no_wait argument
- Better API documentation

### Changed

- Blocking consumers can now also have multiple workers
- Better exception handling in blocking consumers
- Reduced cyclomatic complexity in many methods

## [1.0.4] - 2021-11-16

### Added

- Can configure tcp keepalive settings with ?tcp_keepalive=60:10:3, (idle, interval, count)
- Can configure tcp nodelay settings with ?tcp_nodelay
- Support for AMQP Transactions

### Fixed

- Each connection is now using 95% less memory, 37KB/connection

## [1.0.3] - 2021-10-08

### Fixed

- Handle CloseOk write errors
- Using a closed channel would break connection

## [1.0.2] - 2021-09-21

### Changed

- Raise ChannelClosedError on write if channel is closed

## [1.0.1] - 2021-04-01

### Fixed

- Avoid trying to cancel already closed consumers
- Version is reported correctly

## [1.0.0] - 2021-03-23

### Changed

- Crystal 1.0.0 compability

## [0.6.6] - 2021-02-26

### Fixed

- Expect FlowOk after sending/setting Flow mode

## [0.6.5] - 2021-02-23

### Added

- Support for websockets

## [0.6.4] - 2021-02-07

### Fixed

- AMQP::Client::Connection::ClosedException is not wrapped as AMQP::Client::Error

## [0.6.3] - 2021-02-02

### Added

- All exceptions raised in this lib do now inherit from AMQP::Client::Error

## [0.6.2] - 2021-01-27

### Changed

- Default connect timeout is increased to 15s
- No default write timeout (was 15s before)
- By default we set the connection name to the name of the executable

### Fixed

- Blocking consumers are closed when connection is closed by broker
- Update for crystal 0.36.0

## [0.6.1] - 2020-08-28

### Changed

- Doesn't try to declare the default exchange

### Added

- work_pool parameter to Channel#basic_consume and Queue#subscribe with how many fibers that should process incoming messages, default 1

## [0.6.0] - 2020-08-04

### Added

- Channel#basic_publish can now publish a Bytes array directly

### Changed

- Queue#unsubscribe and Channel#basic_cancel doesn't take the no_wait argument anymore
- By default wait for Connection::CloseOk before returning

### Fixed

- When a consumer is canceled, we wait for CancelOk before we delete the consumer handler

## [0.5.20] - 2020-06-11

### Added

- Connection#close now as a `no_wait` argument (default to true) to wait for CloseOk from the server

## [0.5.19] - 2020-06-11

### Fixed

- Faster deliveries, by removing Log.context.set

## [0.5.18] - 2020-05-06

### Changed

- Socket buffer size set to 16KB (up from 8KB)

### Added

- Can set connection name, via URL (?name=MyConn) or the parameter `name`

## [0.5.17] - 2020-05-05

### Changed

- Default channel_max is now 1024 (more than ~8000 channels will deplete the stack memory)
- Connection#channel can now accepts any type of Int

### Fixed

- Bug when opening many channels

## [0.5.16] - 2020-04-12

### Fixed

- Crystal 0.34 compability

### Changed

- Uses the new Log module instead of Logger

## [0.5.15] - 2020-04-07

### Fixed

- Don't try catch Errno, it's removed in crystal 0.34

## [0.5.14] - 2020-03-25

### Fixed

- Default to vhost '/' if path in URI is empty

## [0.5.13] - 2020-03-25

### Fixed

- Close socket if connection establishing fails

## [0.5.12] - 2020-03-24

### Fixed

- Connection#channel(&block) now properly closes the channel after the block returns

## [0.5.11] - 2020-03-23

### Changed

- Setting progname of Logger to amqp-client.cr

### Fixed

- read_loop doesn't log errors on connection close

## [0.5.10] - 2020-03-23

### Fixed

- Negotiate channel_max and frame_max correctly
- Multi threading safety, a write lock is used when sending frame

## [0.5.9] - 2020-03-19

### Fixed

- Prevent double close, closing a closed connection won't raise exception

## [0.5.8] - 2020-03-19

### Changed

- An exception is now raised when sending frames if the server closed the connection

## [0.5.7] - 2020-03-10

### Added

- Queue#message_count and Queue#consumer_count methods (does a passive declare)

### Fixed

- Hostname in the URI amqp:///vhost are replaced with localhost

## [0.5.6] - 2020-02-24

### Fixed

- Multi-threading safety

## [0.5.5] - 2020-02-13

### Fixed

- Channel#wait_for_confirm raises ClosedException if channel is closed when returning

## [0.5.4] - 2020-02-13

### Added

- Channel#on_confirm(msgid, &blk) calls the block when the specific message is confirmed

### Fixed

- wait_for_confirm is now fiber safe

## [0.5.3] - 2020-02-12

### Added

- You can now pass an URI to the constructor

### Changed

- ArgumentError if Channel#wait_for_confirm parameter is less than 1
- Don't log warning of server consumer cancellation if connection/channel is closed

## [0.5.2] - 2020-02-11

### Changed

- The logger writes to STDERR instead of STDOUT

## [0.5.1] - 2020-02-10

### Added

- Messages from Channel#basic_get now includes a message_count property (that is how many msgs are left in the queue)

## [0.5.0] - 2020-02-04

### Added

- Allow publishing IO objects and manually setting the bytesize (for IO objects that doesn't support IO#bytesize)

### Changed

- Message deliveries/returns are process in a separate fiber so not to block frame processing
- Deliveries, returns and confirms are now added to unbounded internal dequeues
- Connection and channel close now use reply code 200 and no reply text

## [0.4.5] - 2019-10-11

### Added

- Queue#subscribe and Channel#basic_consume can now be blocked (until canceled)

## [0.4.4] - 2019-09-30

### Fixes

- Crystal 0.31.x deprecated URI.unescape, replaced with URI.decode_www_form

## [0.4.3] - 2019-09-23

### Fixed

- basic_nack sends a Nack and not a reject, thank you @jgaskins for the PR
