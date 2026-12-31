### QUIC network plugin (Netty 4.2)
- Mutual TLS on every connection. Every message goes on a stream, which QUIC retransmits: a lost datagram waited for
  Aspen's own retries, and bursts overflow receive buffers even on loopback. Only 1-byte keepalives are datagrams.
- Messages of 1024 encoded bytes or less share one small-message stream (the pool when it is full); larger ones use a
  round-robin pool of `streamsPerConnection` (4). Messages are dropped (never queued) when over budget.
- UDP sockets request 16 MiB buffers; a smaller OS grant is logged. With epoll, packets go out in UDP GSO batches and
  come in through GRO and `recvmmsg` (`udpOffload`), and path MTU discovery, with don't-fragment set, raises them from
  1200 to `maxUdpPayloadBytes` (1452).
- The plugin never copies payloads on send, but Netty QUIC copies a frame with heap-backed parts (heap `DataBuffer`
  payloads) into one direct buffer when writing it. Payloads are copied exactly once on receive.
- Netty releases the frame of a failed stream write, except when that copy throws (an `OutOfMemoryError` once direct
  memory is exhausted): it fails the write and leaves the frame. `QuicConnection.writeDone` releases whatever is left
  of a failed write's frame (`QuicConnectionSuite` covers it with an allocator that fails large direct buffers).
  Likewise `QuicheQuicChannel.doClose` allocates packet buffers before it closes its streams (which fails and releases
  their queued writes), and a throw there skips that step silently, so `QuicConnection.close` closes its own streams
  after the channel.
- Send buffering (`QuicConfig`): one host-wide `SendBudget` (a quarter of the heap, at least 256 MiB) shared by all
  connections; a connection may queue below its floor (256 KiB) always, or below its ceiling (a quarter of that
  budget, at least 64 MiB) while the shared budget has room. `StreamDelayReport` (per connection, once a second) logs a stream whose writes waited over 500 ms, or the
  small-message stream's over 100 ms (it carries only small messages, so any wait there is a stall). A stalled event
  loop delays every stream it owns: `QuicNet.ioExecutors` hands each loop to the process's lag probes (host:
  `Host.startLagProbes`; client: `ClientSession`), which log `quic event loop <i> queue delay <ms>ms`.
  `sendFailed` rate-limits (`LogRateLimit`, 10 s) the warn for a send that threw. The
  pre-handshake queue has its own bound (16 MiB) outside the shared budget
- Client gossip: a client sends `ClientGossip` to all its relays, since one may have died unnoticed, on the caller's
  thread so that `awaitPendingMessagesSent` covers it. Arriving directly at a host it is a submission: the host spreads
  it through membership and to its subscribers. Other gossip arriving directly at a host is ignored
- Client-to-client connections (`QuicConnection.peerClient`): a client given a `ClientListenConfig` binds a server port,
  and `QuicNet.peerConnections` holds outbound connections by `ClientEndpoint`. Peers are trusted less than hosts: only
  the listening end accepts messages, only `ClientMessage`, in frames of at most `PeerFrameBytes`; anything else closes
  the connection, or a peer could forge store responses. No keepalives, so unused ones close at the idle timeout. Losses
  are logged at debug
- Stale host endpoint repair: after `peerQueryDelay` (2 min) of failed dials to a host reported online, it asks
  `peerQueryFanout` (3) peers (clients ask their relays). Newer answers replace the entry.
- Envelopes carry the intended HostId. A host receiving one meant for another HostId drops it and replies `WrongHost`
  (rate-limited per connection). A handshake certificate UUID mismatch is treated the same way. Either marks the entry
  known-wrong, drops sends to it, and starts the peer query immediately.
- Large-message tests need the 4 GiB heap set in `.jvmopts`
