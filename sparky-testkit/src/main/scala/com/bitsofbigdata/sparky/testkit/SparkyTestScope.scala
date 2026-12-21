package com.bitsofbigdata.sparky.testkit

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

/** One invocation. Names are physical identifiers. Application code receives ordinary strings. */
@com.bitsofbigdata.sparky.Experimental
final class SparkyTestScope private[testkit] (
    context: SparkyTestContext, val id: String, val displayName: String, val spark: SparkSession)
    extends AutoCloseable {

  private val policy = context.cleanup
  private val sequence = new AtomicLong()
  private val owner = Thread.currentThread()
  private var closed = false
  private var callbacks = List.empty[Runnable]
  private var topics: ScopedKafka = _
  private val root = TestStorage.newBase(id)
  private val schemas = mutable.LinkedHashSet.empty[String]
  private val tables = mutable.LinkedHashSet.empty[(String, String)]
  private val previous = SparkSession.getActiveSession
  val paths: SparkyPaths = new SparkyPaths(displayName, Some(root))

  try {
    SparkSession.setActiveSession(spark)
    spark.sparkContext.addJobTag(id)
    if (context.privateSchema) {
      spark.sql(s"CREATE DATABASE spark_catalog.$id")
      schemas += id
      spark.catalog.setCurrentCatalog("spark_catalog")
      spark.catalog.setCurrentDatabase(id)
    }
  } catch {
    case t: Throwable =>
      try cleanCatalog() catch { case e: Throwable => t.addSuppressed(e) }
      restoreSession()
      throw t
  }

  private def restoreSession(): Unit = {
    spark.sparkContext.removeJobTag(id)
    previous match {
    case Some(s) => SparkSession.setActiveSession(s)
    case None => SparkSession.clearActiveSession()
    }
  }

  private[testkit] def checkOpen(): Unit = synchronized {
    if (closed) throw new IllegalStateException(s"Test scope $id is closed")
  }

  private def identifier(value: String): String = {
    require(value.matches("[A-Za-z0-9_]+"), s"Expected a simple SQL identifier: $value")
    value
  }

  def name(value: String): String = {
    require(value.matches("[A-Za-z0-9_.-]+") && value != "." && value != "..", "Expected a resource name")
    id + "_" + value
  }
  def path(value: String): String = { name(value); s"$root/$value" }
  def newPath(value: String): String = paths.newPath(value)
  def newTableName(value: String): String = name(identifier(value)) + "_" + sequence.incrementAndGet()

  def kafka: ScopedKafka = synchronized {
    checkOpen()
    if (topics == null) topics = new ScopedKafka(this, context.kafkaServer, context.exclusive)
    topics
  }

  def createSchema(label: String): String = synchronized {
    checkOpen()
    val db = name(identifier(label))
    spark.sql(s"CREATE DATABASE spark_catalog.$db")
    schemas += db
    db
  }

  /** Explicitly transfer ownership of a schema or table in the session catalog. */
  def registerSchema(schema: String): Unit = synchronized {
    checkOpen()
    require(schema.startsWith(id + "_"), "Only schemas in this test's namespace may be registered")
    schemas += identifier(schema)
  }
  def registerTable(schema: String, table: String): Unit = synchronized {
    checkOpen()
    require(schemas.contains(schema) || table.startsWith(id + "_"), "Expected a test-owned table")
    tables += identifier(schema) -> identifier(table)
  }

  def onClose(action: Runnable): Unit = synchronized {
    checkOpen()
    callbacks ::= java.util.Objects.requireNonNull(action)
  }
  def manage[A <: AutoCloseable](client: A): A = {
    onClose(() => client.close())
    client
  }

  private def cleanCatalog(): Unit = {
    if (policy.deleteTables) tables.foreach { case (db, table) =>
      spark.sql(s"DROP TABLE IF EXISTS spark_catalog.`$db`.`$table`")
    }
    schemas.toSeq.reverse.foreach { db =>
      val qualified = s"spark_catalog.`$db`"
      if (policy.deleteSchemas && policy.deleteTables) spark.sql(s"DROP DATABASE IF EXISTS $qualified CASCADE")
      else if (spark.catalog.databaseExists(qualified)) {
        val entries = spark.sql(s"SHOW TABLES IN $qualified").collect().filterNot(_.getBoolean(2))
        if (policy.deleteTables) entries.foreach { row =>
          val table = row.getString(1).replace("`", "``")
          spark.sql(s"DROP TABLE IF EXISTS $qualified.`$table`")
        }
        if (policy.deleteSchemas && entries.isEmpty) spark.sql(s"DROP DATABASE IF EXISTS $qualified RESTRICT")
      }
    }
  }

  /** Call on the thread that opened the scope, after all asynchronous test work has joined. */
  override def close(): Unit = finish(failed = false)

  def finish(failed: Boolean): Unit = {
    synchronized {
      if (closed) return
      require(Thread.currentThread() eq owner, "Finish the Sparky scope on its opening thread")
      closed = true
    }
    var failure: Throwable = null
    def attempt(f: => Unit): Unit = try f catch {
      case t: Throwable => if (failure == null) failure = t else if (failure ne t) failure.addSuppressed(t)
    }
    try {
      if (policy.stopStructuredStreamingQueries) attempt { spark.streams.active.foreach(q => attempt(q.stop())) }
      if (policy.cancelSparkJobs) attempt { spark.sparkContext.cancelJobsWithTag(id) }
      callbacks.foreach(action => attempt(action.run()))
      val retain = (failed && policy.keepOnFailure) || failure != null || spark.streams.active.nonEmpty
      if (retain) LoggerFactory.getLogger(getClass).warn(s"Retained resources for $displayName ($id) under $root")
      else {
        if (topics != null) attempt { topics.cleanup(policy, context.resetBroker) }
        attempt { cleanCatalog() }
        if (failure == null && policy.deleteTestDirectory && policy.deleteTables &&
            !TestPaths.keepTestDirs) attempt {
          val path = new org.apache.hadoop.fs.Path(root)
          val fs = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
          if (!fs.delete(path, true) && fs.exists(path)) throw new java.io.IOException(s"Cannot delete $root")
        }
      }
    } finally {
      attempt(restoreSession())
      context.release()
    }
    if (failure != null) throw failure
  }
}
