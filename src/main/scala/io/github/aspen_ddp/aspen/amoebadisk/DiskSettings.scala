package io.github.aspen_ddp.aspen.amoebadisk

/** When a WRITE completes: after it is durable, or from memory with durability at FLUSH/FUA */
enum WriteCache(val label: String):
  case WriteThrough extends WriteCache("write-through")
  case WriteBack extends WriteCache("write-back")

object WriteCache:
  def parse(s: String): Option[WriteCache] = values.find(_.label == s)

/** Whether one host serves the disk, or several do with ALUA failover between them */
enum DiskAccess(val label: String):
  case Single extends DiskAccess("single")
  case Alua extends DiskAccess("alua")

object DiskAccess:
  def parse(s: String): Option[DiskAccess] = values.find(_.label == s)

/** The settings of a disk, stored under one config key so that one revision requirement covers both and two
  * concurrent changes cannot together make an invalid pair
  */
final case class DiskSettings(writeCache: WriteCache = WriteCache.WriteThrough,
                              access: DiskAccess = DiskAccess.Single):

  /** The reason these settings cannot be used, if any */
  def invalid: Option[String] =
    if access == DiskAccess.Alua && writeCache == WriteCache.WriteBack then
      Some("an alua disk must be write-through: a failover would lose writes acknowledged from memory")
    else
      None

  def toArray: Array[Byte] = Array(writeCache.ordinal.toByte, access.ordinal.toByte)

object DiskSettings:
  def fromArray(arr: Array[Byte]): DiskSettings =
    if arr.length != 2 || arr(0) < 0 || arr(0) >= WriteCache.values.length || arr(1) < 0 ||
      arr(1) >= DiskAccess.values.length then
      throw IllegalArgumentException(s"malformed disk settings: ${arr.toList}")
    DiskSettings(WriteCache.fromOrdinal(arr(0)), DiskAccess.fromOrdinal(arr(1)))
