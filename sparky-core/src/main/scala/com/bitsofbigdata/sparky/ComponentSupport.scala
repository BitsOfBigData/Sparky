package com.bitsofbigdata.sparky

import java.util.ServiceLoader

import scala.jdk.CollectionConverters._

/**
 * Implementation of one [[SparkyComponents]] value, registered in
 * `META-INF/services/com.bitsofbigdata.sparky.ComponentSupport` of the component's module.
 */
trait ComponentSupport {
  def component: SparkyComponents

  /** Groups (wiring and tuning) the component adds to a profile of `level`. */
  def groups(level: ProfileLevel): Seq[ConfGroup]

  /** Fails with a readable message when the library itself is missing from the classpath. */
  def checkClasspath(): Unit = ()

  /** Adjusts resolved session options before the session is built (e.g. defaulting catalog warehouse). */
  def adjustOptions(options: Map[String, String]): Map[String, String] = options
}

object ComponentSupport {

  private def loader: ClassLoader =
    Option(Thread.currentThread().getContextClassLoader).getOrElse(getClass.getClassLoader)

  private def loaded: Map[SparkyComponents, ComponentSupport] =
    ServiceLoader.load(classOf[ComponentSupport], loader).asScala.map(s => s.component -> s).toMap

  def apply(component: SparkyComponents): ComponentSupport = {
    val support = loaded.getOrElse(component, throw new IllegalStateException(
      s"sparky: component $component needs the ${component.artifact()} module on the classpath"))
    support.checkClasspath()
    support
  }

  def isAvailable(component: SparkyComponents): Boolean = loaded.contains(component)
}
