package com.bitsofbigdata.sparky.iothub
package sparkytestkit

import com.bitsofbigdata.sparky.testkit.DeltaTesting.{deltaOperations, deltaVersion}
import com.bitsofbigdata.sparky.testkit.JobAssertions.assertSingleStage

/** Checks only this project has: on Delta's history and on Spark's jobs, with testkit helpers. */
class DeltaCommitsSpec extends IotHubSuite {

  test("a batch MERGEs last_reading, and a run without new messages commits nothing") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(5), 1.0)
    hub.runBatch()
    assert(deltaOperations(spark, hub.config.lastReadingPath).last == "MERGE")
    val tables = Seq(hub.config.metersPath, hub.config.readingsPath, hub.config.lastReadingPath, hub.config.rejectedPath)
    val versions = tables.map(deltaVersion(spark, _))
    hub.run()
    assert(tables.map(deltaVersion(spark, _)) == versions)
  }

  test("reading last_reading back needs no shuffle stage (checked from profile planRewrites on)") {
    val hub = newHub()
    hub.meter("M-1")
    hub.reading("M-1", at(5), 1.0)
    hub.runBatch()
    assert(assertSingleStage(spark)(hub.lastReadings.collect()).length == 1)
  }
}
