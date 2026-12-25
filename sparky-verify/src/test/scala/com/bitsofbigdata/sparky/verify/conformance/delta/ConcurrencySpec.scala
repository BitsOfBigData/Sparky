package com.bitsofbigdata.sparky.verify.conformance.delta

import com.bitsofbigdata.sparky.ProfileLevel
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.util.Try

import com.bitsofbigdata.sparky.verify.conformance.Mode
import io.delta.exceptions.DeltaConcurrentModificationException
import org.apache.spark.sql.delta.sparky.InMemoryMergeCommand
import org.apache.spark.sql.functions._

/**
 * N4: concurrent writers are outside nano's guarantees (single writer), but they are not silently
 * lost: nano's in-memory DML commits through Delta's optimistic transaction with a whole-table
 * read, so a commit that happened while it ran makes it fail with Delta's conflict exception.
 */
class ConcurrencySpec extends DeltaDualModeSuite {

  override protected def requiredLevel: ProfileLevel = ProfileLevel.PATCHED_ENGINE

  test("a commit during an in-memory MERGE makes the MERGE fail with a Delta conflict, nothing is lost") {
    env.withMode(spark, Mode.Profile) {
      val s = spark
      import s.implicits._
      val path = newPath("concurrent")
      Seq((1, "a"), (2, "b")).toDF("id", "v").write.format("delta").save(path)

      // the MERGE source blocks (inside the MERGE's transaction) until the other writer has committed
      val sourceReached = new CountDownLatch(1)
      val otherCommitted = new CountDownLatch(1)
      val gate = udf { (id: Int) =>
        sourceReached.countDown()
        otherCommitted.await(30, TimeUnit.SECONDS)
        id
      }.asNondeterministic()
      val runs = InMemoryMergeCommand.runs.get()
      val merge = Future {
        Try(table(path).as("t")
          .merge(Seq((2, "B")).toDF("id", "v").select(gate(col("id")).as("id"), col("v")).as("s"), "t.id = s.id")
          .whenMatched().updateAll().execute())
      }
      assert(sourceReached.await(30, TimeUnit.SECONDS), "MERGE did not start")
      Seq((3, "c")).toDF("id", "v").write.format("delta").mode("append").save(path)
      otherCommitted.countDown()
      val result = Await.result(merge, 60.seconds)

      assert(InMemoryMergeCommand.runs.get() > runs, s"nano MERGE did not run: ${InMemoryMergeCommand.lastFallbackReason}")
      assert(result.isFailure, "the MERGE must not commit over a concurrent commit it did not see")
      assert(result.failed.get.isInstanceOf[DeltaConcurrentModificationException], result.failed.get.toString)
      assert(intStrings(delta(path)) == Seq((1, "a"), (2, "b"), (3, "c")), "the concurrent append is kept, the MERGE not applied")

      // retried, it applies on top of the concurrent commit
      table(path).as("t").merge(Seq((2, "B")).toDF("id", "v").as("s"), "t.id = s.id").whenMatched().updateAll().execute()
      assert(intStrings(delta(path)) == Seq((1, "a"), (2, "B"), (3, "c")))
    }
  }
}
