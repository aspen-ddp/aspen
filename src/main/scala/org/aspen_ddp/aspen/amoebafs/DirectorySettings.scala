package org.aspen_ddp.aspen.amoebafs

import java.util.UUID

import org.aspen_ddp.aspen.amoebafs.impl.simple.SimpleImplementations
import org.aspen_ddp.aspen.client.ObjectAllocatorId

/** What a directory sets for everything created in and below it. A setting it lacks is that of its nearest
  * ancestor with one
  *
  * @param inodeAllocator allocates the inodes of every file type
  * @param directoryAllocator allocates the tree nodes of directories, and the index tree nodes of files
  * @param dataAllocator allocates the segments of files. Has one fixed IDA
  * @param fileImplementation the type UUID of the FileImplementation of regular files
  * @param directoryImplementation the type UUID of the FileImplementation of directories
  */
case class DirectorySettings(inodeAllocator: Option[ObjectAllocatorId] = None,
                             directoryAllocator: Option[ObjectAllocatorId] = None,
                             dataAllocator: Option[ObjectAllocatorId] = None,
                             fileImplementation: Option[UUID] = None,
                             directoryImplementation: Option[UUID] = None)

/** A change of a directory's settings. None leaves a setting as it is, Some(None) removes it */
case class SettingsChange(inodeAllocator: Option[Option[ObjectAllocatorId]] = None,
                          directoryAllocator: Option[Option[ObjectAllocatorId]] = None,
                          dataAllocator: Option[Option[ObjectAllocatorId]] = None,
                          fileImplementation: Option[Option[UUID]] = None,
                          directoryImplementation: Option[Option[UUID]] = None):

  def isEmpty: Boolean = this == SettingsChange()

  def applyTo(settings: DirectorySettings): DirectorySettings =
    DirectorySettings(
      inodeAllocator = inodeAllocator.getOrElse(settings.inodeAllocator),
      directoryAllocator = directoryAllocator.getOrElse(settings.directoryAllocator),
      dataAllocator = dataAllocator.getOrElse(settings.dataAllocator),
      fileImplementation = fileImplementation.getOrElse(settings.fileImplementation),
      directoryImplementation = directoryImplementation.getOrElse(settings.directoryImplementation))

/** @param source the directory that sets it. None for the filesystem's default */
case class Setting[T](value: T, source: Option[DirectoryPointer])

/** The settings that apply to what is created in a directory */
case class EffectiveSettings(inodeAllocator: Setting[ObjectAllocatorId],
                             directoryAllocator: Setting[ObjectAllocatorId],
                             dataAllocator: Setting[ObjectAllocatorId],
                             fileImplementation: Setting[UUID],
                             directoryImplementation: Setting[UUID])

object EffectiveSettings:

  /** @param chain a directory's own settings, then those of each ancestor, up to the root's */
  def apply(chain: List[(DirectoryPointer, DirectorySettings)],
            defaultAllocator: ObjectAllocatorId): EffectiveSettings =

    def nearest[T](setting: DirectorySettings => Option[T], default: T): Setting[T] =
      chain.iterator
        .flatMap((directory, settings) => setting(settings).map(Setting(_, Some(directory))))
        .nextOption()
        .getOrElse(Setting(default, None))

    EffectiveSettings(
      inodeAllocator = nearest(_.inodeAllocator, defaultAllocator),
      directoryAllocator = nearest(_.directoryAllocator, defaultAllocator),
      dataAllocator = nearest(_.dataAllocator, defaultAllocator),
      fileImplementation = nearest(_.fileImplementation, SimpleImplementations.RegularFile.typeUUID),
      directoryImplementation = nearest(_.directoryImplementation, SimpleImplementations.Directory.typeUUID))
