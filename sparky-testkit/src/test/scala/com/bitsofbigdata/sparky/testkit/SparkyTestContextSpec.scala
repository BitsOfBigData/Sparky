package com.bitsofbigdata.sparky.testkit

import java.nio.file.{Files, Paths}
import java.util.concurrent.{CyclicBarrier, Executors, TimeUnit}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

class SparkyTestContextSpec extends AnyFunSuite {
  test("one context, duplicate diagnostics, active-test guard and restart") {
    val first = SparkyTestContext.builder().config("spark.sql.session.timeZone", "UTC").build()
    assert(SparkyTestContext.current() eq first)
    assert(intercept[IllegalStateException](SparkyTestContext.builder().build()).getCause != null)
    val t = first.openTest()
    try {
      assert(t.spark.conf.get("spark.sql.session.timeZone") == "UTC")
      intercept[IllegalStateException](first.destroy())
      assert(t.path("checkpoint") == t.path("checkpoint"))
      assert(t.newPath("table") != t.newPath("table"))
      intercept[IllegalArgumentException](t.path("../escape"))
    } finally { t.close(); t.close(); first.destroy() }
    assert(!SparkyTestContext.isInitialized())
    val next = SparkyTestContext.builder().exclusive(true).build()
    try {
      first.destroy()
      assert(SparkyTestContext.current() eq next)
      next.withSparky { scope =>
        assert(scope.spark.range(3).count() == 3)
        intercept[IllegalStateException](next.openTest())
        ()
      }
    } finally next.destroy()
  }

  test("two simultaneous tests own independent default schemas, names and checkpoint paths") {
    val env = SparkyTestContext.builder().build()
    val workers = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(workers)
    val barrier = new CyclicBarrier(2)
    try {
      val results = Await.result(Future.sequence(Seq(1L, 2L).map { value => Future {
        env.run("same name") { t =>
          t.spark.sql("CREATE TABLE orders (id BIGINT) USING parquet")
          t.spark.sql(s"INSERT INTO orders VALUES ($value)")
          barrier.await(60, TimeUnit.SECONDS)
          assert(t.spark.table("orders").head().getLong(0) == value)
          (t.id, t.path("checkpoint"), t.name("orders"))
        }
      }}), 120.seconds)
      assert(results.map(_._3).distinct.size == 2)
      env.run("verify cleanup") { t =>
        results.foreach { case (id, path, _) =>
          assert(!t.spark.catalog.databaseExists(id))
          assert(!Files.exists(Paths.get(path).getParent))
        }
      }
    } finally { workers.shutdownNow(); env.destroy() }
  }

  test("all finalizers run in reverse order and preserve the original error") {
    val env = SparkyTestContext.builder().cleanup(Cleanup.keepDataOnFailure()).build()
    var events = List.empty[Int]
    var retained = ""
    try {
      val error = intercept[IllegalArgumentException] {
        env.run("failure") { t =>
          retained = t.path("retained")
          Files.createFile(Paths.get(retained))
          t.onClose(() => { events ::= 1 })
          t.onClose(() => { events ::= 2; throw new IllegalStateException("closing") })
          throw new IllegalArgumentException("body")
        }
      }
      assert(events == List(1, 2))
      assert(error.getMessage == "body")
      assert(error.getSuppressed.map(_.getMessage).toList == List("closing"))
      assert(Files.exists(Paths.get(retained)))
    } finally env.destroy()
  }

  test("reset requires a disposable exclusive broker") {
    intercept[IllegalArgumentException](SparkyTestContext.builder().resetBrokerBetweenTests(true).build())
    intercept[IllegalArgumentException](SparkyTestContext.builder().exclusive(true)
      .kafkaConnect("localhost:9092").resetBrokerBetweenTests(true).build())
    assert(!SparkyTestContext.isInitialized())
  }

  test("Docker scopes share one server, never claim a conflicting topic, and clean only their own names") {
    assume(TestStorage.dockerAvailable)
    val env = SparkyTestContext.builder().build()
    try {
      env.run("outer") { a =>
        val first = a.kafka.createTopic("orders")
        a.kafka.send(first, "one")
        val second = env.run("inner") { b =>
          assert(a.kafka.bootstrapServers == b.kafka.bootstrapServers)
          val other = b.kafka.createTopic("orders")
          b.kafka.send(other, "two")
          assert(b.kafka.readStrings(other).get(0) == "two")
          val collision = b.name("existing")
          env.kafkaServer.broker.createTopic(collision)
          intercept[java.util.concurrent.ExecutionException](b.kafka.createTopic("existing"))
          intercept[IllegalArgumentException](b.kafka.registerTopic(first))
          b.kafka.newConsumerGroupId("unused")
          (other, collision)
        }
        assert(!env.kafkaServer.broker.topics().contains(second._1))
        assert(env.kafkaServer.broker.topics().contains(second._2))
        assert(a.kafka.readStrings(first).get(0) == "one")
      }
    } finally env.destroy()
  }

  test("keeping tables forbids cascade, even when schema deletion is enabled") {
    val env = SparkyTestContext.builder()
      .cleanup(Cleanup.builder().deleteTables(false).deleteSchemas(true).build()).build()
    try {
      val schema = env.run("seed") { t =>
        t.spark.sql("CREATE TABLE orders (id INT) USING parquet")
        t.id
      }
      env.run("inspect") { t =>
        assert(t.spark.catalog.tableExists(s"$schema.orders"))
        t.spark.sql(s"DROP DATABASE $schema CASCADE")
      }
    } finally env.destroy()
  }

  test("exclusive broker reset also removes unregistered topics") {
    assume(TestStorage.dockerAvailable)
    val env = SparkyTestContext.builder().exclusive(true).resetBrokerBetweenTests(true).build()
    try {
      env.run("first") { t =>
        assert(t.kafka.createTopic("literal") == "literal")
        env.kafkaServer.broker.createTopic("unregistered")
      }
      env.run("second") { t =>
        assert(env.kafkaServer.broker.topics().isEmpty)
        assert(t.kafka.createTopic("literal") == "literal")
      }
    } finally env.destroy()
  }
}
