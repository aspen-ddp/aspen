package io.github.aspen_ddp.aspen.amoebadisk

/** Errors reported by the virtual disk engine */
sealed abstract class AmoebaDiskError(msg: String) extends Exception(msg)

object AmoebaDiskError:
  /** Malformed request, e.g. unaligned offset or length */
  final case class InvalidRequest(msg: String) extends AmoebaDiskError(msg)
  /** Request extends past the end of the disk */
  final case class OutOfRange(msg: String) extends AmoebaDiskError(msg)
  /** The disk is now owned by a newer writer */
  case object Fenced extends AmoebaDiskError("disk is fenced by a newer writer")
  final case class DiskFailed(reason: String) extends AmoebaDiskError(s"disk failed: $reason")
  final case class DiskNotFound(name: String) extends AmoebaDiskError(s"disk not found: $name")
  final case class DiskAlreadyExists(name: String) extends AmoebaDiskError(s"disk already exists: $name")
  final case class InvalidGeometry(reason: String) extends AmoebaDiskError(s"invalid geometry: $reason")
  case object NotOwner extends AmoebaDiskError("this handle does not own the disk")
