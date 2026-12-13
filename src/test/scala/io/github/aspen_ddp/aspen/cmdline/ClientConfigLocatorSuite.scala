package io.github.aspen_ddp.aspen.cmdline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import ClientConfigLocator.{ConfigEnv, Located, SystemEnv}

class ClientConfigLocatorSuite extends AnyFunSuite with Matchers:

  /** A temp tree holding a systems directory (as XDG_CONFIG_HOME), and a work tree to search from */
  private def withTree[T](fn: (Map[String, String], os.Path) => T): T =
    val dir = os.temp.dir(prefix = "config-locator", deleteOnExit = false)
    try
      val work = dir / "work"
      os.makeDir.all(work / "a" / "b")
      fn(Map("XDG_CONFIG_HOME" -> (dir / "xdg").toString), work)
    finally
      os.remove.all(dir)

  private def addSystem(env: Map[String, String], name: String): os.Path =
    val file = ClientConfigLocator.systemFile(env, name)
    os.write(file, "", createFolders = true)
    file

  private def locate(env: Map[String, String], cwd: os.Path, client: ClientArgs = ClientArgs()): Located =
    ClientConfigLocator.locate(client, env, cwd)

  private def failure(env: Map[String, String], cwd: os.Path, client: ClientArgs = ClientArgs()): String =
    intercept[ConfigError](locate(env, cwd, client)).getMessage

  test("--config wins over the environment and the directory search"):
    withTree: (env0, work) =>
      os.write(work / "aspen-client-config.yaml", "")
      val chosen = work / "chosen.yaml"
      os.write(chosen, "")
      addSystem(env0, "prod")
      val env = env0 + (SystemEnv -> "prod")
      locate(env, work, ClientArgs(configFile = Some(chosen))) shouldBe Located(chosen, "--config", implicitly = false)

  test("--system names a file in the systems directory"):
    withTree: (env, work) =>
      val prod = addSystem(env, "prod")
      locate(env + (ConfigEnv -> "/elsewhere.yaml"), work, ClientArgs(system = Some("prod"))) shouldBe
        Located(prod, "--system prod", implicitly = false)

  test("an unknown system lists the configured ones"):
    withTree: (env, work) =>
      failure(env, work, ClientArgs(system = Some("prod"))) should include("no systems are configured")
      addSystem(env, "test")
      addSystem(env, "dev")
      os.write(ClientConfigLocator.systemsDir(env) / "notes.txt", "")
      failure(env, work, ClientArgs(system = Some("prod"))) should include("configured systems: dev, test")

  test("ASPEN_CLIENT_CONFIG names the config, relative to the current directory"):
    withTree: (env, work) =>
      os.write(work / "aspen-client-config.yaml", "")
      os.write(work / "a" / "mine.yaml", "")
      locate(env + (ConfigEnv -> "mine.yaml"), work / "a") shouldBe
        Located(work / "a" / "mine.yaml", s"$ConfigEnv=mine.yaml", implicitly = true)
      failure(env + (ConfigEnv -> "missing.yaml"), work) should include(s"${work / "missing.yaml"}, which does not exist")

  test("ASPEN_SYSTEM names a system"):
    withTree: (env, work) =>
      val prod = addSystem(env, "prod")
      locate(env + (SystemEnv -> "prod"), work) shouldBe Located(prod, s"$SystemEnv=prod", implicitly = true)
      failure(env + (SystemEnv -> "../prod"), work) should include(s"$SystemEnv: Invalid system name")

  test("both environment variables set is an error, but an empty one is unset"):
    withTree: (env, work) =>
      val prod = addSystem(env, "prod")
      failure(env + (ConfigEnv -> prod.toString) + (SystemEnv -> "prod"), work) should
        include(s"Both $ConfigEnv and $SystemEnv are set")
      locate(env + (ConfigEnv -> "") + (SystemEnv -> "prod"), work).file shouldBe prod

  test("the search finds the nearest config at or above the current directory"):
    withTree: (env, work) =>
      os.write(work / "aspen-client-config.yaml", "")
      locate(env, work / "a" / "b") shouldBe
        Located(work / "aspen-client-config.yaml", s"found in $work", implicitly = true)
      os.write(work / "a" / "aspen-client-config.yaml", "")
      locate(env, work / "a" / "b").file shouldBe work / "a" / "aspen-client-config.yaml"
      locate(env, work / "a").file shouldBe work / "a" / "aspen-client-config.yaml"

  test("finding no config says every way to name one"):
    withTree: (env, work) =>
      val msg = failure(env, work / "a")
      Seq("--config", "--system", ConfigEnv, SystemEnv, "aspen-client-config.yaml").foreach(msg should include(_))
      msg should not include "Configured systems"
      addSystem(env, "prod")
      failure(env, work / "a") should include("Configured systems: prod.")

  test("the systems directory follows XDG_CONFIG_HOME"):
    ClientConfigLocator.systemsDir(Map("XDG_CONFIG_HOME" -> "/cfg")) shouldBe os.Path("/cfg/aspen/systems")
    ClientConfigLocator.systemsDir(Map("XDG_CONFIG_HOME" -> "")) shouldBe os.home / ".config" / "aspen" / "systems"
    ClientConfigLocator.systemsDir(Map.empty) shouldBe os.home / ".config" / "aspen" / "systems"

  test("system names are plain file names"):
    Seq("prod", "test-2", "a.b").foreach(n => ClientConfigLocator.validateSystemName(n) shouldBe Right(()))
    Seq("", ".hidden", "a/b", "a\\b", "a b").foreach: n =>
      ClientConfigLocator.validateSystemName(n).isLeft shouldBe true

  test("a found config must belong to the user, or under sudo to the user who ran it"):
    ClientConfigLocator.trustedOwner("alice", "alice", Map.empty) shouldBe true
    ClientConfigLocator.trustedOwner("mallory", "alice", Map.empty) shouldBe false
    ClientConfigLocator.trustedOwner("alice", "root", Map("SUDO_USER" -> "alice")) shouldBe true
    ClientConfigLocator.trustedOwner("mallory", "root", Map("SUDO_USER" -> "alice")) shouldBe false
    ClientConfigLocator.trustedOwner("alice", "bob", Map("SUDO_USER" -> "alice")) shouldBe false
