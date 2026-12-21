package com.bitsofbigdata.sparky

import org.scalatest.funsuite.AnyFunSuite

/** sparky-core's tests do not have sparky-kafka on the classpath. */
class MissingModuleSpec extends AnyFunSuite {

  test("SparkyExtensions.dockerKafka() without the sparky-kafka module says which dependency to add") {
    val e = intercept[IllegalStateException](SparkyExtensions.dockerKafka())
    assert(e.getMessage.contains("SparkyExtensions.dockerKafka() needs the module sparky-kafka"), e.getMessage)
    val line = SparkyLibraries.sparkLine
    val scalaBin = SparkyLibraries.scalaBinaryVersion
    assert(e.getMessage.contains(s""""com.bitsofbigdata" %% "sparky-kafka-spark_$line""""))
    assert(e.getMessage.contains(s"""testImplementation("com.bitsofbigdata:sparky-kafka-spark_${line}_$scalaBin:"""))
    assert(e.getMessage.contains(s"<artifactId>sparky-kafka-spark_${line}_$scalaBin</artifactId>"))
    assert(e.getMessage.contains("sparky-all"))
  }
}
