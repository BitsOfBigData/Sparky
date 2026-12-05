package com.bitsofbigdata.sparky.iothub
package sparkytestkit

import org.apache.spark.sql.Row

/** Meters from the devices topic, MERGEd into Delta by meterNumber. */
class MeterSpec extends IotHubSuite {

  test("new meters are inserted with their details") {
    val hub = newHub()
    hub.meter("M-1", location = "Gdansk", deviceId = "dev-a", meterType = "water")
    hub.runBatch()
    assertRows(hub.meters.select("meterNumber", "deviceId", "location", "meterType", "active"))(
      Row("M-1", "dev-a", "Gdansk", "water", true))
  }

  test("a later batch updates the meter by meterNumber, no duplicate rows") {
    val hub = newHub()
    hub.meter("M-1", location = "Gdansk", updatedAt = at(0))
    hub.run()
    hub.meter("M-1", location = "Sopot", updatedAt = at(30))
    hub.run()
    assertRows(hub.meters.select("meterNumber", "location"))(Row("M-1", "Sopot"))
  }

  test("several updates of one meter in a batch: the newest updatedAt wins") {
    val hub = newHub()
    hub.meter("M-1", location = "B", updatedAt = at(20))
    hub.meter("M-1", location = "C", updatedAt = at(30))
    hub.meter("M-1", location = "A", updatedAt = at(10))
    hub.runBatch()
    assertRows(hub.meters.select("location"))(Row("C"))
  }

  test("an update older than the stored meter is ignored") {
    val hub = newHub()
    hub.meter("M-1", location = "new", updatedAt = at(60))
    hub.run()
    hub.meter("M-1", location = "stale", updatedAt = at(10))
    hub.run()
    assertRows(hub.meters.select("location"))(Row("new"))
  }
}
