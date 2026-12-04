
import scalapb.compiler.Version.scalapbVersion

lazy val root = (project in file(".")).
  settings(

    name         := "aspen",
    version      := "0.1-SNAPSHOT",
    scalaVersion := "3.7.3",
    organization := "io.github.aspen-ddp",
    homepage     := Some(url("https://github.com/aspen-ddp/aspen")),
      
    scalacOptions ++= Seq("-feature", "-deprecation"), //, "-rewrite", "-source", "3.7-migration"),

    resolvers += "mvnrepository" at "https://mvnrepository.com/artifact/",
    
    resolvers += "dCache Repository" at "https://download.dcache.org/nexus/content/repositories/releases",
    resolvers += "Oracle Repository" at "https://download.oracle.com/maven",
    resolvers += "sonatype-nexus-snapshots" at "https://oss.sonatype.org/content/repositories/snapshots",

    libraryDependencies ++= Seq(
      "org.scalatest"                    %% "scalatest"               % "3.2.18" % "test",
      "com.github.blemale"               %% "scaffeine"               % "5.2.1" % "compile",
      // Used only for text ordering (LexicalKeyOrdering). Pinned: a new version can reorder existing trees
      "com.ibm.icu"                      %  "icu4j"                   % "78.3",
      "org.rocksdb"                      %  "rocksdbjni"              % "8.11.3",
      "com.github.luben"                 %  "zstd-jni"                % "1.5.6-4",
      "com.github.scopt"                 %% "scopt"                   % "4.1.0",
      "com.outr"                         %% "scribe"                  % "3.19.0",
      "com.outr"                         %% "scribe-slf4j2"           % "3.19.0",
      "org.dcache"                       %  "nfs4j-core"              % "0.24.0",
      "org.yaml"                         %  "snakeyaml"               % "1.25",
      "io.scalecube"                     %  "scalecube-cluster"       % "2.7.12",
      "com.thesamet.scalapb"             %% "scalapb-runtime"         % scalapbVersion % "protobuf",
      "com.lihaoyi"                      %% "os-lib"                  % "0.11.5",
      "org.bouncycastle"                 %  "bcprov-jdk18on"          % "1.80",
      "org.bouncycastle"                 %  "bcpkix-jdk18on"          % "1.80",
      "io.netty"                         %  "netty-codec-classes-quic" % "4.2.19.Final",
      // Native QUIC for every platform it is published for except Windows; Quic.isAvailable is false elsewhere
      "io.netty"                         %  "netty-codec-native-quic" % "4.2.19.Final" classifier "linux-x86_64"
                                                                                       classifier "linux-aarch_64"
                                                                                       classifier "osx-x86_64"
                                                                                       classifier "osx-aarch_64",
      // Linux only: QuicNet falls back to NIO without it
      "io.netty"                         %  "netty-transport-native-epoll" % "4.2.19.Final" classifier "linux-x86_64",
      // amoeba-disk serve's org.kernel.TCMUService1 D-Bus service (targetcli)
      "com.github.hypfvieh"              %  "dbus-java-core"          % "5.2.2",
      "com.github.hypfvieh"              %  "dbus-java-transport-native-unixsocket" % "5.2.2",
    ),

    // Include the Backblaze Java source files during compilation
    Compile / unmanagedSourceDirectories += baseDirectory.value / "submodules" / "JavaReedSolomon" / "src" / "main" / "java",

    // Applications built on Aspen use its test fixtures (TestNetwork, IntegrationTestSuite and others): "test->test"
    Test / publishArtifact := true,
    // publishLocal is rerun after every change those applications should see, so it skips the slow documentation jars
    Compile / packageDoc / publishArtifact := false,
    Test / packageDoc / publishArtifact := false,

    // Keep Markdown (CLAUDE.md guides, DESIGN.md) out of the jar. sbt never copies them, but IDE builds that share
    // the classes directory copy non-source files from source roots, and packageBin ships whatever is there
    Compile / packageBin / mappings ~= (_.filterNot { case (_, path) => path.endsWith(".md") })
  )

  Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-W", "10", "5")
  Test / testOptions += Tests.Setup(cl => cl.loadClass("io.github.aspen_ddp.aspen.TestLoggingConfig$").getField("MODULE$").get(null))

 Compile / PB.targets := Seq(
  scalapb.gen(flatPackage = true) -> (Compile / sourceManaged).value
 )
