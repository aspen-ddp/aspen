package org.aspen_ddp.aspen.cmdline

import org.aspen_ddp.aspen.common.HLCTimestamp
import org.aspen_ddp.aspen.common.eventlog.EventLogReader
import org.aspen_ddp.aspen.common.ida.RandomAccessReedSolomon
import org.aspen_ddp.aspen.server.host.{DeviceIo, HealthProbe}

import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** The options of every `aspen` command */
case class AspenArgs(mode:String="",
                     hostDirectory:os.Path=null,
                     client:ClientArgs=ClientArgs(),
                     hostName:String="",
                     storeName:String="",
                     force:Boolean=false,
                     deviceId:String="",
                     deviceName:String="",
                     address:String="",
                     host:String="",
                     port:Int=0,
                     dataPort:Int=Main.DefaultDataPort,
                     httpPort:Int=CommandSupport.DefaultHttpPort,
                     storeTransferPort:Int=Main.DefaultStoreTransferPort,
                     newPoolName: String="",
                     idaType: String="",
                     width:Int=0,
                     readThreshold:Int=0,
                     writeThreshold:Int=0,
                     cellSize:Int=RandomAccessReedSolomon.DefaultCellSize,
                     deviceSetName:String="",
                     maximumStoreSize:Long=0L,
                     maxSliceSize:Option[Int]=None,
                     backend:String="rocksdb",
                     maxObjectSize:Option[Int]=None,
                     segmentCount:Option[Int]=None,
                     allowAnyIda:Boolean=false,
                     newGroupMetadata:Boolean=false,
                     metadataGroup:Option[String]=None,
                     setId:String="",
                     newSetName:String="",
                     newSetLevel:Int=0,
                     parentSetName:String="",
                     newGroupName:String="",
                     poolName:String="",
                     srcGroupName:String="",
                     newGroupLevel:Int=0,
                     entityRef:String="",
                     fsName:String="",
                     diskName:String="",
                     diskSize:Long=0L,
                     diskBlockSize:Int=4096,
                     diskGroupName:String="",
                     rebalancePeriod:Option[String]=None,
                     rebalancePeriodUnit:Option[String]=None,
                     eventSince:Option[HLCTimestamp]=None,
                     eventUntil:Option[HLCTimestamp]=None,
                     eventType:Option[UUID]=None,
                     eventLimit:Option[Int]=None,
                     eventTimeout:FiniteDuration=EventLogReader.DefaultReadTimeout,
                     observerFactory:String="",
                     observerConfigFile:Option[os.Path]=None,
                     exportsFile:Option[os.Path]=None,
                     loadJars:Option[String]=None,
                     storeThreads:Option[Int]=None,
                     deviceIoThreads:Int=DeviceIo.Config().dataThreads,
                     deviceReadBound:Int=DeviceIo.Config().readBound,
                     deviceProbeInterval:Int=HealthProbe.Config().interval.toSeconds.toInt,
                     deviceHangThreshold:Int=HealthProbe.Config().hangThreshold.toSeconds.toInt,
                     outputClientConfig:Option[os.Path]=None) extends ProgramArgs[AspenArgs]:
  def withMode(mode: String): AspenArgs = copy(mode = mode)
  def withClient(client: ClientArgs): AspenArgs = copy(client = client)
