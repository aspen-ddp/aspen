package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{AspenClient, RegisteredTypeFactory}

trait RootManagerFactory extends RegisteredTypeFactory:
  
  def createRootManager(client: AspenClient, data: Array[Byte]): RootManager
