package io.github.aspen_ddp.aspen

import org.scalatest.BeforeAndAfter

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers


class FileBasedTests extends AnyFunSuite with Matchers with BeforeAndAfter {
  var tdir: os.Path = scala.compiletime.uninitialized
  var tdirMgr: TempDirManager = scala.compiletime.uninitialized

  before {
    tdirMgr = new TempDirManager
    tdir = tdirMgr.tdir
    preTest()
  }

  after {
    preTempDirDeletion()

    tdirMgr.delete()
  }

  def preTest(): Unit = {}
  def preTempDirDeletion(): Unit = ()
}
