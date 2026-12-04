package io.github.aspen_ddp.aspen.amoebadisk.tcmu

/** A target port of a TCMU device's LUN: the SCSI relative target port id, its transport protocol id and whether the
  * kernel's target portal group is enabled.
  */
final case class TargetPort(relativeId: Int, protocolId: Int, enabled: Boolean)

/** One of a device's ALUA target port groups, as configfs shows it. */
final case class PortGroup(name: String, id: Int, preferred: Boolean, implicitTransSecs: Int, ports: List[TargetPort])

/** A device's port groups, sorted by id and without `default_tg_pt_gp`. A group that no LUN uses has no ports. */
final case class PortGroups(all: List[PortGroup]):
  /** The one group with an enabled port, and its first enabled port. */
  def local: Either[String, (PortGroup, TargetPort)] =
    all.filter(_.ports.exists(_.enabled)) match
      case Nil => Left("no port group has an enabled port")
      case g :: Nil => Right((g, g.ports.find(_.enabled).get))
      case gs => Left(s"more than one port group has an enabled port: ${gs.map(_.name).mkString(", ")}")
