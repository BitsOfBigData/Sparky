package com.bitsofbigdata.sparky

import org.scalatest.funsuite.AnyFunSuite

class ApiStatusSpec extends AnyFunSuite {
  test("session and profile selection remain stable, tuning and wiring have explicit exceptions") {
    Seq(SparkySession.getClass, classOf[SparkySession.Builder], SparkyProfiles.getClass,
      classOf[Profile], classOf[ProfileLevel], classOf[SparkyComponents]).foreach { c =>
      assert(c.isAnnotationPresent(classOf[Stable]), c.getName)
    }
    assert(classOf[Profile].getMethod("groups").isAnnotationPresent(classOf[Experimental]))
    assert(classOf[ComponentSupport].isAnnotationPresent(classOf[InternalApi]))
    assert(classOf[KafkaBroker].isAnnotationPresent(classOf[Experimental]))
  }
}
