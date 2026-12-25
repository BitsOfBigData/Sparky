package org.apache.spark.scheduler

import java.lang.reflect.{Field, Modifier}
import java.util.{Collections, IdentityHashMap}
import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.{Partitioner, SparkContext}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.trees.TreeNode
import org.apache.spark.sql.execution.{SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DataType
import org.apache.spark.util.AccumulatorV2

/**
 * Finds out whether a job runs functions of the user: closures of RDD operations are fields of the
 * lineage's RDDs, and Spark SQL's closures hold the operator (or evaluator factory) they belong to, whose
 * expressions hold UDFs, aggregators and the functions of typed operations. Unknown or too large
 * object graphs count as user code: that costs a copy, never a wrong result.
 */
@com.bitsofbigdata.sparky.InternalApi
object UserCode {
  private val MaxObjects = 5000

  private val internalPrefixes = Seq("org.apache.spark.", "io.delta.", "org.apache.iceberg.", "org.apache.hadoop.",
    "org.apache.parquet.", "scala.", "java.", "javax.", "jdk.", "sun.", "com.sun.",
    "com.bitsofbigdata.sparky.InlineSparkContext", "com.bitsofbigdata.sparky.delta.",
    "com.bitsofbigdata.sparky.iceberg.", "com.bitsofbigdata.sparky.kafka.")

  private final class ClassInfo(val internal: Boolean, val fields: Array[Field])
  private val classes = new ConcurrentHashMap[Class[_], ClassInfo]()

  private def info(c: Class[_]): ClassInfo = {
    val known = classes.get(c)
    if (known != null) known
    else {
      val internal = internalPrefixes.exists(c.getName.startsWith)
      val fields = if (!internal) Array.empty[Field] else
        Iterator.iterate[Class[_]](c)(_.getSuperclass).takeWhile(k => k != null && k != classOf[Object] && k != classOf[RDD[_]])
          .flatMap(_.getDeclaredFields).filter(f => !Modifier.isStatic(f.getModifiers) && !f.getType.isPrimitive).toArray
      fields.foreach(_.setAccessible(true))
      val i = new ClassInfo(internal, fields)
      classes.put(c, i)
      i
    }
  }

  /** Whether a job over `rdd` that ends in `func` runs user functions. */
  def isIn(rdd: RDD[_], func: AnyRef): Boolean =
    try {
      val search = new Search
      search.add(func)
      search.addRdd(rdd)
      search.run()
    } catch { case NonFatal(_) => true } // e.g. a field of a JDK class that is not open to reflection

  private final class Search {
    private val seen = Collections.newSetFromMap(new IdentityHashMap[AnyRef, java.lang.Boolean]())
    private val stack = mutable.ArrayBuffer.empty[AnyRef]

    def add(o: Any): Unit = o match {
      case null | _: RDD[_] | _: SparkContext | _: Broadcast[_] | _: AccumulatorV2[_, _] | _: Partitioner | _: SQLConf |
          _: InternalRow | _: DataType | _: Attribute | _: Class[_] | _: String | _: Number | _: java.lang.Boolean |
          _: java.util.Properties | _: scala.reflect.ClassTag[_] =>
      case o: AnyRef => if (seen.add(o)) stack += o
    }

    def addRdd(rdd: RDD[_]): Unit = {
      val visited = mutable.HashSet.empty[Int]
      val todo = mutable.ArrayBuffer[RDD[_]](rdd)
      while (todo.nonEmpty) {
        val r = todo.remove(todo.size - 1)
        if (visited.add(r.id)) {
          stack += r
          r.dependencies.foreach(d => todo += d.rdd)
        }
      }
    }

    def run(): Boolean = {
      while (stack.nonEmpty) {
        if (seen.size > MaxObjects) return true
        if (visit(stack.remove(stack.size - 1))) return true
      }
      false
    }

    /** True for a user object; otherwise queues what `o` holds. */
    private def visit(o: AnyRef): Boolean = o match {
      case w: WholeStageCodegenExec =>
        w.child.foreach(p => elements(p))
        false
      case t: TreeNode[_] if info(t.getClass).internal => elements(t); false
      case a: Array[AnyRef] => a.foreach(add); false
      case _: Array[_] => false
      case s: scala.collection.Seq[_] => s.foreach(add); false
      case s: scala.collection.Set[_] => s.foreach(add); false
      case m: scala.collection.Map[_, _] => m.foreach { case (k, v) => add(k); add(v) }; false
      case _ =>
        val i = info(o.getClass)
        if (!i.internal) return true
        if (descend(o)) i.fields.foreach(f => add(f.get(o)))
        false
    }

    /** Constructor arguments; other operators have RDDs of their own in the lineage. */
    private def elements(t: TreeNode[_]): Unit = t match {
      case p: SparkPlan => p.productIterator.foreach { case _: SparkPlan => ; case x => add(x) }
      case e: Expression => e.productIterator.foreach(add); e.children.foreach(add)
      case _ => // logical plans kept by commands and relations do not run in tasks
    }

    private def descend(o: AnyRef): Boolean = {
      val name = o.getClass.getName
      o.isInstanceOf[RDD[_]] || name.contains("$Lambda") || name.contains("$anonfun") || name.contains("$anon$") ||
        o.isInstanceOf[Product] || name.contains("Evaluator") || name.contains("Projection") || name.contains("Predicate") ||
        name.startsWith("org.apache.spark.api.") || o.isInstanceOf[org.apache.spark.sql.expressions.Aggregator[_, _, _]]
    }
  }
}
