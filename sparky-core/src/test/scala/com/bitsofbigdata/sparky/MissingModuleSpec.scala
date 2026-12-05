package com.bitsofbigdata.sparky

import org.scalatest.funsuite.AnyFunSuite

/** sparky-core's tests do not have sparky-kafka on the classpath. */
class MissingModuleSpec extends AnyFunSuite {

  test("SparkyExtensions.InMemoryKafka without the sparky-kafka module says which dependency to add") {
    val e = intercept[IllegalStateException](SparkyExtensions.InMemoryKafka)
    assert(e.getMessage.contains("SparkyExtensions.InMemoryKafka needs the module sparky-kafka"), e.getMessage)
    assert(e.getMessage.contains("\"com.bitsofbigdata\" %% \"sparky-kafka-spark_4.2\""))
    assert(e.getMessage.contains("testImplementation(\"com.bitsofbigdata:sparky-kafka-spark_4.2_2.13:"))
    assert(e.getMessage.contains("<artifactId>sparky-kafka-spark_4.2_2.13</artifactId>"))
    assert(e.getMessage.contains("sparky-all"))
  }
}
