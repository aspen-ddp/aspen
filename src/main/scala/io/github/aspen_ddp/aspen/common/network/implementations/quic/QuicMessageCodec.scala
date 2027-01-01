package io.github.aspen_ddp.aspen.common.network.implementations.quic

import io.netty.buffer.{ByteBuf, ByteBufAllocator, ByteBufInputStream, ByteBufOutputStream, CompositeByteBuf, Unpooled}
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.transaction.ObjectUpdate

import java.nio.ByteBuffer
import java.util.UUID

/** Wire format for the QUIC network plugin (all integers big-endian).
  *
  * {{{
  * stream frame := frameLen:u64   prefixLen:u32  prefix  section*     frameLen = 4 + prefixLen + sum(sectionLen)
  * prefix       := headerLen:u32  header  auxLen:u32  aux  nSections:u32  sectionLen:u32 * nSections
  * }}}
  *
  * Bulk payloads travel as sections so they are never copied into protobuf on send. Every message goes on a stream:
  * only keepalives are sent as datagrams (see `QuicConnection`).
  */
object QuicMessageCodec:

  /** Messages of at most this many encoded bytes are small: see `Encoded.isSmall` */
  val SmallMessageBytes: Int = 1024
  val FrameLengthSize: Int = 8

  /** Owns `prefix` (pooled) until converted or released. `sections` are the sender's DataBuffers, never copied. */
  final class Encoded(val prefix: ByteBuf, val sections: Array[DataBuffer]):
    private var consumed = false

    /** 4 + prefix.readableBytes + sum of section sizes */
    val size: Long =
      var total = 4L + prefix.readableBytes()
      var i = 0
      while i < sections.length do
        total += sections(i).size
        i += 1
      total

    /** Whether it goes on its connection's small-message stream rather than the pool for large ones */
    def isSmall: Boolean = size <= SmallMessageBytes

    /** A composite of [frameLen + prefixLen], prefix and read-only wrappers of the sections. Consumes this. */
    def toStreamFrame(alloc: ByteBufAllocator): CompositeByteBuf =
      require(!consumed, "Encoded already consumed")
      consumed = true
      val frame = alloc.compositeBuffer(sections.length + 2)
      try
        val head = alloc.buffer(FrameLengthSize + 4)
        head.writeLong(size) // frameLen = 4 + prefixLen + sections
        head.writeInt(prefix.readableBytes())
        frame.addComponent(true, head)
        frame.addComponent(true, prefix) // frame now owns prefix
        sections.foreach: s =>
          if s.size > 0 then
            frame.addComponent(true, Unpooled.wrappedBuffer(s.asReadOnlyBuffer()))
        frame
      catch
        case t: Throwable =>
          // components added so far are released with the frame. prefix is released here only if not yet added
          val added = frame.numComponents() >= 2
          frame.release()
          if !added then
            prefix.release()
          throw t

    def release(): Unit =
      if !consumed then
        consumed = true
        prefix.release()

  /** A decoded message plus the destination HostId the sender stamped on it, if any */
  final case class Received(msg: Message, toHost: Option[HostId])

  final case class Prefix(header: codec.Message, aux: ByteBuffer, sectionSizes: Array[Int]):
    override def equals(other: Any): Boolean = other match
      case that: Prefix => header == that.header && aux == that.aux &&
        java.util.Arrays.equals(sectionSizes, that.sectionSizes)
      case _ => false

    override def hashCode: Int = (header, aux, java.util.Arrays.hashCode(sectionSizes)).##

  // ============================================================================
  // Encoding
  // ============================================================================

  private def toMsg(msg: Message): codec.Message.Msg = msg match
    case m: HostHeartbeat => codec.Message.Msg.HostHeartbeat(Codec.encode(m))
    case m: TxPrepare => codec.Message.Msg.Prepare(Codec.encode(m))
    case m: TxPrepareResponse => codec.Message.Msg.PrepareResponse(Codec.encode(m))
    case m: TxAccept => codec.Message.Msg.Accept(Codec.encode(m))
    case m: TxAcceptResponse => codec.Message.Msg.AcceptResponse(Codec.encode(m))
    case m: TxResolved => codec.Message.Msg.Resolved(Codec.encode(m))
    case m: TxCommitted => codec.Message.Msg.Committed(Codec.encode(m))
    case m: TxFinalized => codec.Message.Msg.Finalized(Codec.encode(m))
    case m: TxHeartbeat => codec.Message.Msg.Heartbeat(Codec.encode(m))
    case m: TxStatusRequest => codec.Message.Msg.StatusRequest(Codec.encode(m))
    case m: TxStatusResponse => codec.Message.Msg.StatusResponse(Codec.encode(m))
    case m: TxUnknownStore => codec.Message.Msg.UnknownStore(Codec.encode(m))
    case m: Read => codec.Message.Msg.Read(Codec.encode(m))
    case m: TransactionCompletionQuery => codec.Message.Msg.TransactionCompletionQuery(Codec.encode(m))
    case m: ReadResponse => codec.Message.Msg.ReadResponse(Codec.encode(m))
    case m: TransactionCompletionResponse => codec.Message.Msg.TransactionCompletionResponse(Codec.encode(m))
    case m: CurrentAllocationsRequest => codec.Message.Msg.CurrentAllocationsRequest(Codec.encode(m))
    case m: CurrentAllocationsReply => codec.Message.Msg.CurrentAllocationsReply(Codec.encode(m))
    case m: OpenWriteHold => codec.Message.Msg.OpenWriteHold(Codec.encode(m))
    case m: WriteHoldOpened => codec.Message.Msg.WriteHoldOpened(Codec.encode(m))
    case m: AdmitWrites => codec.Message.Msg.AdmitWrites(Codec.encode(m))
    case m: WritesDrained => codec.Message.Msg.WritesDrained(Codec.encode(m))
    case m: ReleaseWriteHold => codec.Message.Msg.ReleaseWriteHold(Codec.encode(m))
    case m: TransactionFinalized => codec.Message.Msg.TxFinalized(Codec.encode(m))
    case m: TransactionResolved => codec.Message.Msg.TxResolved(Codec.encode(m))
    case m: TransactionVote => codec.Message.Msg.TxVote(Codec.encode(m))
    case m: StartStoreTransfer => codec.Message.Msg.StartStoreTransfer(Codec.encode(m))
    case m: CheckStorageDevice => codec.Message.Msg.CheckStorageDevice(Codec.encode(m))
    case m: ServiceMessage => codec.Message.Msg.ServiceMessage(Codec.encode(m))
    case m: ExecuteSystemTask => codec.Message.Msg.ExecuteSystemTask(Codec.encode(m))
    case m: DeliverSystemTaskMessage => codec.Message.Msg.DeliverSystemTaskMessage(Codec.encode(m))
    case m: StoreSweptQuery => codec.Message.Msg.StoreSweptQuery(Codec.encode(m))
    case m: StoreSweptReply => codec.Message.Msg.StoreSweptReply(Codec.encode(m))
    case m: StoreMoved => codec.Message.Msg.StoreMoved(Codec.encode(m))
    case m: HostEndpointChanged => codec.Message.Msg.HostEndpointChanged(Codec.encode(m))
    case m: StoreOffline => codec.Message.Msg.StoreOffline(Codec.encode(m))
    case m: StoreArrived => codec.Message.Msg.StoreArrived(Codec.encode(m))
    case m: ArrivedStoreStatusRequest => codec.Message.Msg.ArrivedStoreStatusRequest(Codec.encode(m))
    case m: ClientGossip => codec.Message.Msg.ClientGossip(Codec.encode(m))
    case m: ClientMessage => codec.Message.Msg.ClientMessage(Codec.encode(m))
    case m: ClusterTransportMessage => codec.Message.Msg.ClusterTransport(Codec.encode(m))
    case m: GossipSubscribe => codec.Message.Msg.GossipSubscribe(Codec.encode(m))
    case m: HostOnlineStatus => codec.Message.Msg.HostOnlineStatus(Codec.encode(m))
    case m: HostEndpointQuery => codec.Message.Msg.HostEndpointQuery(Codec.encode(m))
    case m: HostEndpointAnswer => codec.Message.Msg.HostEndpointAnswer(Codec.encode(m))
    case m: WrongHost => codec.Message.Msg.WrongHost(Codec.encode(m))

  private val NoSections: Array[DataBuffer] = Array.empty[DataBuffer]

  private def writeUUID(bb: ByteBuffer, id: UUID): Unit =
    bb.putLong(id.getMostSignificantBits)
    bb.putLong(id.getLeastSignificantBits)

  /** Returns (message used for the header, aux bytes, sections) */
  private def split(msg: Message): (Message, ByteBuffer, Array[DataBuffer]) = msg match
    case m: TxPrepare =>
      val auxSize = 4 + 16 * m.objectUpdates.size
      val aux = ByteBuffer.allocate(auxSize)
      aux.putInt(m.objectUpdates.size)
      m.objectUpdates.foreach(u => writeUUID(aux, u.objectId.uuid))
      aux.flip()
      (m, aux, m.objectUpdates.map(_.data).toArray)

    case m @ ReadResponse(_, _, _, _, Right(cs)) if cs.objectData.exists(!_.isEmpty) =>
      (m.copy(result = Right(cs.copy(objectData = None))), ByteBuffer.allocate(0), Array(cs.objectData.get))

    case m => (m, ByteBuffer.allocate(0), NoSections)

  def encode(msg: Message, alloc: ByteBufAllocator, toHost: Option[HostId] = None): Encoded =
    val (headerMsg, aux, sections) = split(msg)
    val header = codec.Message(msg = toMsg(headerMsg), toHost = toHost.map(h => Codec.encodeUUID(h.uuid)))
    val headerLen = header.serializedSize
    val prefixLen = 4 + headerLen + 4 + aux.remaining() + 4 + 4 * sections.length
    val prefix = alloc.buffer(prefixLen)
    try
      prefix.writeInt(headerLen)
      val out = new ByteBufOutputStream(prefix)
      header.writeTo(out)
      out.flush()
      prefix.writeInt(aux.remaining())
      prefix.writeBytes(aux.duplicate())
      prefix.writeInt(sections.length)
      sections.foreach(s => prefix.writeInt(s.size))
      new Encoded(prefix, sections)
    catch
      case t: Throwable =>
        prefix.release()
        throw t

  // ============================================================================
  // Decoding
  // ============================================================================

  private def parseHeader(buf: ByteBuf): Either[String, codec.Message] =
    try
      Right(codec.Message.parseFrom(new ByteBufInputStream(buf)))
    catch
      case t: Throwable => Left(s"Failed to parse protobuf header: $t")

  /** `buf` holds exactly the prefix bytes. Does not release or advance `buf`. */
  def parsePrefix(buf: ByteBuf): Either[String, Prefix] =
    try
      val base = buf.readerIndex()
      val end = base + buf.readableBytes()
      var pos = base

      def readLen(what: String): Either[String, Int] =
        if end - pos < 4 then
          Left(s"Truncated prefix reading $what")
        else
          val v = buf.getInt(pos)
          pos += 4
          if v < 0 then Left(s"Negative $what: $v") else Right(v)

      def readBytes(n: Int, what: String): Either[String, Int] =
        if n > end - pos then
          Left(s"$what length $n exceeds remaining ${end - pos} bytes")
        else
          val start = pos
          pos += n
          Right(start)

      for
        headerLen <- readLen("headerLen")
        headerPos <- readBytes(headerLen, "header")
        auxLen <- readLen("auxLen")
        auxPos <- readBytes(auxLen, "aux")
        nSections <- readLen("nSections")
        _ <- if nSections.toLong * 4 > (end - pos).toLong then Left(s"Section count $nSections exceeds prefix") else Right(())
        sizes <- {
          val arr = new Array[Int](nSections)
          var err: Option[String] = None
          var i = 0
          while err.isEmpty && i < nSections do
            readLen("sectionLen") match
              case Right(n) => arr(i) = n
              case Left(e) => err = Some(e)
            i += 1
          err.toLeft(arr)
        }
        _ <- if pos != end then Left(s"${end - pos} unexpected trailing bytes in prefix") else Right(())
        header <- parseHeader(buf.slice(headerPos, headerLen))
      yield
        val auxBytes = new Array[Byte](auxLen)
        buf.getBytes(auxPos, auxBytes)
        Prefix(header, ByteBuffer.wrap(auxBytes), sizes)
    catch
      case t: Throwable => Left(s"Failed to parse prefix: $t")

  /** sections.length must equal prefix.sectionSizes.length; reconstructs the Message */
  def assemble(prefix: Prefix, sections: Array[DataBuffer]): Either[String, Received] =
    assembleMessage(prefix, sections).map(m => Received(m, prefix.header.toHost.map(u => HostId(Codec.decodeUUID(u)))))

  private def assembleMessage(prefix: Prefix, sections: Array[DataBuffer]): Either[String, Message] =
    if sections.length != prefix.sectionSizes.length then
      Left(s"Expected ${prefix.sectionSizes.length} sections but got ${sections.length}")
    else if sections.indices.exists(i => sections(i).size != prefix.sectionSizes(i)) then
      Left("Section sizes do not match the prefix")
    else
      try
        prefix.header.msg match
          case codec.Message.Msg.Prepare(p) => assemblePrepare(p, prefix.aux.duplicate(), sections)
          case codec.Message.Msg.ReadResponse(r) =>
            if sections.length > 1 then
              Left("ReadResponse carries at most one section")
            else
              val rr = Codec.decode(r)
              (rr.result, sections.headOption) match
                case (Right(cs), Some(data)) => Right(rr.copy(result = Right(cs.copy(objectData = Some(data)))))
                case (Left(_), Some(_)) => Left("ReadResponse error result cannot carry a data section")
                case _ => Right(rr)
          case other if sections.nonEmpty => Left(s"Unexpected ${sections.length} sections for message")
          case codec.Message.Msg.HostHeartbeat(r) => Right(Codec.decode(r))
          case codec.Message.Msg.Read(r) => Right(Codec.decode(r))
          case codec.Message.Msg.PrepareResponse(r) => Right(Codec.decode(r))
          case codec.Message.Msg.Accept(r) => Right(Codec.decode(r))
          case codec.Message.Msg.AcceptResponse(r) => Right(Codec.decode(r))
          case codec.Message.Msg.Resolved(r) => Right(Codec.decode(r))
          case codec.Message.Msg.Committed(r) => Right(Codec.decode(r))
          case codec.Message.Msg.Finalized(r) => Right(Codec.decode(r))
          case codec.Message.Msg.Heartbeat(r) => Right(Codec.decode(r))
          case codec.Message.Msg.TransactionCompletionQuery(r) => Right(Codec.decode(r))
          case codec.Message.Msg.StartStoreTransfer(r) => Right(Codec.decode(r))
          case codec.Message.Msg.CheckStorageDevice(r) => Right(Codec.decode(r))
          case codec.Message.Msg.ServiceMessage(r) => Right(Codec.decode(r))
          case codec.Message.Msg.ExecuteSystemTask(r) => Right(Codec.decode(r))
          case codec.Message.Msg.DeliverSystemTaskMessage(r) => Right(Codec.decode(r))
          case codec.Message.Msg.StoreSweptQuery(r) => Right(Codec.decode(r))
          case codec.Message.Msg.StoreSweptReply(r) => Right(Codec.decode(r))
          case codec.Message.Msg.StoreMoved(r) => Right(Codec.decode(r))
          case codec.Message.Msg.HostEndpointChanged(r) => Right(Codec.decode(r))
          case codec.Message.Msg.StoreOffline(r) => Right(Codec.decode(r))
          case codec.Message.Msg.StoreArrived(r) => Right(Codec.decode(r))
          case codec.Message.Msg.ArrivedStoreStatusRequest(r) => Right(Codec.decode(r))
          case codec.Message.Msg.ClientGossip(r) => Right(Codec.decode(r))
          case codec.Message.Msg.ClientMessage(r) => Right(Codec.decode(r))
          case codec.Message.Msg.ClusterTransport(r) => Right(Codec.decode(r))
          case codec.Message.Msg.GossipSubscribe(r) => Right(Codec.decode(r))
          case codec.Message.Msg.HostOnlineStatus(r) => Right(Codec.decode(r))
          case codec.Message.Msg.HostEndpointQuery(r) => Right(Codec.decode(r))
          case codec.Message.Msg.HostEndpointAnswer(r) => Right(Codec.decode(r))
          case codec.Message.Msg.WrongHost(r) => Right(Codec.decode(r))
          case codec.Message.Msg.UnknownStore(r) => Right(Codec.decode(r))
          case codec.Message.Msg.StatusRequest(r) => Right(Codec.decode(r))
          case codec.Message.Msg.StatusResponse(r) => Right(Codec.decode(r))
          case codec.Message.Msg.TransactionCompletionResponse(r) => Right(Codec.decode(r))
          case codec.Message.Msg.CurrentAllocationsRequest(r) => Right(Codec.decode(r))
          case codec.Message.Msg.CurrentAllocationsReply(r) => Right(Codec.decode(r))
          case codec.Message.Msg.OpenWriteHold(r) => Right(Codec.decode(r))
          case codec.Message.Msg.WriteHoldOpened(r) => Right(Codec.decode(r))
          case codec.Message.Msg.AdmitWrites(r) => Right(Codec.decode(r))
          case codec.Message.Msg.WritesDrained(r) => Right(Codec.decode(r))
          case codec.Message.Msg.ReleaseWriteHold(r) => Right(Codec.decode(r))
          case codec.Message.Msg.TxResolved(r) => Right(Codec.decode(r))
          case codec.Message.Msg.TxFinalized(r) => Right(Codec.decode(r))
          case codec.Message.Msg.TxVote(r) => Right(Codec.decode(r))
          case codec.Message.Msg.Empty => Left("Empty message")
      catch
        case t: Throwable => Left(s"Failed to decode message: $t")

  private def assemblePrepare(p: codec.TxPrepare, aux: ByteBuffer, sections: Array[DataBuffer]): Either[String, Message] =
    if aux.remaining() < 4 then
      Left("TxPrepare aux too short")
    else
      val nUpdates = aux.getInt()
      if nUpdates < 0 || nUpdates.toLong * 16 > aux.remaining() then
        Left(s"Invalid TxPrepare update count $nUpdates")
      else
        val updateIds = Array.fill(nUpdates)(ObjectId(new UUID(aux.getLong(), aux.getLong())))
        if aux.remaining() != 0 then
          Left(s"Invalid TxPrepare aux: ${aux.remaining()} trailing bytes")
        else if nUpdates != sections.length then
          Left(s"TxPrepare expects $nUpdates sections, got ${sections.length}")
        else
          val updates = updateIds.indices.map(i => ObjectUpdate(updateIds(i), sections(i))).toList
          Right(Codec.decode(p, updates))
