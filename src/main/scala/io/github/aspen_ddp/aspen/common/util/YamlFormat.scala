package io.github.aspen_ddp.aspen.common.util

import java.util.UUID

import scala.util.Using

import io.github.aspen_ddp.aspen.AspenError
import org.yaml.snakeyaml.{LoaderOptions, Yaml}
import org.yaml.snakeyaml.constructor.SafeConstructor

object YamlFormat {

  class FormatError(val msg: String) extends AspenError(msg)

  /** Loads and parses the YAML document contained in the given file.
    *
    * The document is fully parsed before the underlying stream is closed, and the stream is
    * closed whether parsing succeeds or fails.
    *
    * Throws FormatError for an empty document. A document that parses to something other than a
    * mapping is returned as-is; the FormatError for that comes later, from the YObject/Required
    * formatters that consume it. Loaded as Object rather than as a map for exactly that reason:
    * a narrower type parameter puts a checkcast at this call site, and a bare string or a
    * sequence would then escape as a ClassCastException instead.
    *
    * Malformed YAML raises SnakeYAML's own YAMLException subclasses -- ScannerException,
    * ParserException, ComposerException -- which are not FormatErrors. A caller guarding this
    * must therefore catch YAMLException too. Main.commandErrorMessage is that caller.
    */
  def loadYamlFile(file: os.Path): Object = {
    val doc = Using.resource(os.read.inputStream(file)) { in =>
      new Yaml(new SafeConstructor(new LoaderOptions)).load[Object](in)
    }

    if (doc == null)
      throw new FormatError(s"Empty YAML document: $file")

    doc
  }

  /** Parses a YAML document already held in memory.
    *
    * Exists so a config fetched over the network can be validated before it is written to disk.
    * Not folded into loadYamlFile: that overload wraps the stream in SnakeYAML's UnicodeReader,
    * which strips a BOM and detects UTF-8 vs UTF-16, whereas a String has already been decoded
    * by whoever produced it.
    *
    * Throws FormatError for an empty document. A document that parses to something other than a
    * mapping is returned as-is; the FormatError for that comes later, from the YObject/Required
    * formatters that consume it. Malformed YAML raises SnakeYAML's own YAMLException subclasses
    * -- ScannerException, ParserException, ComposerException -- which are not FormatErrors. A
    * caller guarding this must therefore catch NonFatal, not FormatError.
    */
  def loadYamlString(yaml: String): Object = {
    val doc = new Yaml(new SafeConstructor(new LoaderOptions)).load[Object](yaml)

    if (doc == null)
      throw new FormatError("Empty YAML document")

    doc
  }

  /** Emits a YAML literal block scalar using the clip (`|`) style, which preserves line breaks
    * and keeps exactly one trailing newline. `text` must therefore end with a newline.
    */
  def yamlBlockScalar(key: String, text: String, indent: String = ""): String = {
    require(text.endsWith("\n"), "block scalar text must end with a newline")
    val sb = new StringBuilder(s"$indent$key: |\n")
    text.stripSuffix("\n").split("\n", -1).foreach { line =>
      sb.append(indent).append("  ").append(line).append("\n")
    }
    sb.toString
  }

  /** Emits `s` as a YAML double-quoted scalar, so values such as bracketed IPv6 addresses
    * or names containing `: ` or `#` parse back as the same string.
    */
  def yamlQuote(s: String): String = {
    val sb = new StringBuilder("\"")
    s.foreach {
      case '"'  => sb.append("\\\"")
      case '\\' => sb.append("\\\\")
      case '\n' => sb.append("\\n")
      case '\t' => sb.append("\\t")
      case c if c < ' ' => sb.append(f"\\x${c.toInt}%02x")
      case c    => sb.append(c)
    }
    sb.append('"').toString
  }

  trait Format[T] {
    def format(o: Object): T
  }

  object YBool extends Format[Boolean] {
    override def format(o: Object): Boolean = o match {
      case v: java.lang.Boolean => v.booleanValue()
      case _ => throw new FormatError(s"Boolean Required")
    }
  }

  object YString extends Format[String] {
    override def format(o: Object): String = o match {
      case v: java.lang.String => v
      case _ => throw new FormatError(s"String Required")
    }
  }

  object YUUID extends Format[UUID] {
    override def format(o: Object): UUID = o match {
      case v: java.lang.String => try {
        UUID.fromString(v)
      } catch {
        case t: Throwable => throw new FormatError(s"Invalid UUID: $t")
      }
      case _ => throw new FormatError(s"String Required")
    }
  }

  object YInt extends Format[Int] {
    override def format(o: Object): Int = o match {
      case v: java.lang.Integer => v.intValue()
      case _ => throw new FormatError(s"Int Required")
    }
  }

  /** The parser picks Integer or Long by magnitude */
  object YLong extends Format[Long] {
    override def format(o: Object): Long = o match {
      case v: java.lang.Integer => v.longValue()
      case v: java.lang.Long => v.longValue()
      case _ => throw new FormatError(s"Long Required")
    }
  }

  object YDouble extends Format[Double] {
    override def format(o: Object): Double = o match {
      case v: java.lang.Double => v.doubleValue()
      case _ => throw new FormatError(s"Double Required")
    }
  }

  case class YList[T](elementFormat: Format[T]) extends Format[List[T]] {
    def get(o: Object): List[T] = format(o)

    override def format(o: Object): List[T] = o match {
      case v: java.util.List[_] =>
        val jl = v.asInstanceOf[java.util.List[Object]]

        import scala.jdk.CollectionConverters._
        var index = 1

        jl.asScala.map { o =>
          try {
            val t = elementFormat.format(o)
            index += 1
            t
          } catch {
            case e: FormatError => throw new FormatError(s"list element $index => ${e.msg}")
          }
        }.toList

      case _ => throw new FormatError(s"List Required")
    }
  }

  trait Attr {
    val name: String
    val required: Boolean
  }

  case class Required[T](name: String, formatter: Format[T]) extends Attr {
    val required = true

    def get(o: Object): T = o match {
      case m: java.util.Map[_,_] =>
        val e = m.get(name)
        if (e == null)
          throw new FormatError(s"Missing required attribute $name")
        try {
          formatter.format(e.asInstanceOf[Object])
        } catch {
          case e: FormatError => throw new FormatError(s"$name => ${e.msg}")
        }
      case _ => throw new FormatError(s"Object Required")
    }
  }

  case class Optional[T](name: String, formatter: Format[T]) extends Attr {
    val required = false

    def get(o: Object): Option[T] = o match {
      case m: java.util.Map[_,_] =>
        val e = m.get(name)
        if (e == null)
          None
        else {
          try {
            Some(formatter.format(e.asInstanceOf[Object]))
          } catch {
            case e: FormatError => throw new FormatError(s"$name => ${e.msg}")
          }
        }
      case _ => throw new FormatError(s"Object Required")
    }
  }

  abstract class YObject[T] extends Format[T] {
    val attrs: List[Attr]

    val allowExtraKeys = false

    def create(o: Object): T

    def format(o: Object): T = o match {
      case m: java.util.Map[_,_] =>
        val requiredKeys = attrs.filter(a => a.required).map(a => a.name).toSet
        val allowedKeys = attrs.map(a => a.name).toSet

        @scala.annotation.tailrec
        def rget(i: java.util.Iterator[Object], keys: Set[String]): Set[String] = if (!i.hasNext) keys else {
          i.next() match {
            case s: String => rget(i, keys + s)
            case _ => throw new FormatError(s"Object attribute names must be strings")
          }
        }

        val keySet = rget(m.keySet().iterator().asInstanceOf[java.util.Iterator[Object]], Set())

        val extraKeys = keySet &~ allowedKeys
        val missingKeys = requiredKeys &~ keySet

        if (missingKeys.nonEmpty) throw new FormatError(s"Missing required keys: $missingKeys")
        if (!allowExtraKeys && extraKeys.nonEmpty) throw new FormatError(s"Unsupported keys: $extraKeys")

        create(o)

      case _ => throw new FormatError(s"Object Required")
    }
  }

  case class Choice[T](name: String, options: Map[String, Format[T]]) extends Format[T] with Attr {
    val required = true

    def get(o: Object): T = format(o)

    def format(o: Object): T = o match {
      case m: java.util.Map[_,_] =>
        val om = m.asInstanceOf[java.util.Map[Object,Object]]

        val o = om.get(name)

        if (o == null)
          throw new FormatError(s"Missing required attribute $name")

        if (!o.isInstanceOf[String])
          throw new FormatError(s"Missing $name must be a string")

        options.get(o.asInstanceOf[String]) match {
          case Some(formatter) =>
            om.remove(name)
            formatter.format(om)
          case None => throw new FormatError(s"Invalid value for attribute $name")
        }
      case _ => throw new FormatError(s"Object Required")
    }
  }

}
