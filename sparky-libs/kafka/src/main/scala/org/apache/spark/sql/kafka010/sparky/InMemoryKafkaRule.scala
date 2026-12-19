package org.apache.spark.sql.kafka010.sparky

import com.bitsofbigdata.sparky.internal.JavaCompat._

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.streaming.{StreamingRelationV2, WriteToStream}
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsWrite, Table, TableCapability}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, SupportsTruncate, Write, WriteBuilder}
import org.apache.spark.sql.execution.datasources.{LogicalRelation, SaveIntoDataSourceCommand}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.SupportsStreamingUpdateAsAppend
import org.apache.spark.sql.kafka010._
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Spark's `KafkaTable` wrapped for Sparky:
 *  - `sparkykafka://` addresses route reads and writes to the in-memory broker;
 *  - real broker addresses apply fast/lean defaults when `SparkyComponents.KAFKA` is active,
 *    and use pooled `AdminClient` / `KafkaConsumer` on `patchedEngine`.
 */
private[kafka010] final class InMemoryKafkaTable(delegate: Table) extends Table with SupportsRead with SupportsWrite {

  override def name(): String = delegate.name()

  @annotation.nowarn("cat=deprecation")
  override def schema(): StructType = delegate.schema()

  override def capabilities(): java.util.Set[TableCapability] = delegate.capabilities()

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    if (InMemoryKafkaOptions.inMemory(options)) {
      () => new InMemoryKafkaScan(options)
    } else {
      val conf = SQLConf.get
      val effective = RealKafkaOptions.tuneReadOptions(options, conf).getOrElse(options)
      if (RealKafkaOptions.pooledClientsEnabled(conf)) () => new PooledRealKafkaScan(effective, delegate)
      else delegate.asInstanceOf[SupportsRead].newScanBuilder(effective)
    }

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
    if (!InMemoryKafkaOptions.inMemory(info.options)) {
      val effective = RealKafkaOptions.tuneWriteInfo(info, SQLConf.get)
      delegate.asInstanceOf[SupportsWrite].newWriteBuilder(effective)
    } else new WriteBuilder with SupportsTruncate with SupportsStreamingUpdateAsAppend {
      private val params = CaseInsensitiveMap(info.options.asScala.toMap)
      private val topic = params.get(KafkaSourceProvider.TOPIC_OPTION_KEY).map(_.trim)
      override def build(): Write = {
        val producerParams = KafkaSourceProvider.kafkaParamsForProducer(params)
        KafkaVersionCompat.validateQuery(
          org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes(info.schema()),
          producerParams,
          topic)
        InMemoryKafkaWrite(topic, producerParams, info.schema())
      }
      override def truncate(): WriteBuilder = this
    }
}

/**
 * Intercepts Spark's `format("kafka")` plans:
 *  - for `sparkykafka://` addresses: routes to Sparky's in-memory broker;
 *  - for real broker addresses: when `SparkyComponents.KAFKA` is enabled (`fastOptions`,
 *    `pooledClients`, `leanProducer`), injects fast test defaults without overriding caller
 *    options and (on `patchedEngine`) pools real `AdminClient` / `KafkaConsumer` connections.
 */
object InMemoryKafkaRule extends Rule[LogicalPlan] {

  private def isKafkaTable(t: Table): Boolean = t.isInstanceOf[KafkaSourceProvider#KafkaTable]

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val conf = SQLConf.get
    plan.transformUpWithSubqueries {
      case r: StreamingRelationV2 if isKafkaTable(r.table) =>
        if (InMemoryKafkaOptions.inMemory(r.extraOptions)) {
          r.copy(table = new InMemoryKafkaTable(r.table))
        } else {
          val tuned = RealKafkaOptions.tuneReadOptions(r.extraOptions, conf)
          val pooled = RealKafkaOptions.pooledClientsEnabled(conf)
          if (pooled) r.copy(table = new InMemoryKafkaTable(r.table), extraOptions = tuned.getOrElse(r.extraOptions))
          else tuned.map(o => r.copy(extraOptions = o)).getOrElse(r)
        }

      case r: DataSourceV2Relation if isKafkaTable(r.table) =>
        if (InMemoryKafkaOptions.inMemory(r.options)) {
          r.copy(table = new InMemoryKafkaTable(r.table))
        } else {
          val tuned = RealKafkaOptions.tuneReadOptions(r.options, conf)
          val pooled = RealKafkaOptions.pooledClientsEnabled(conf)
          if (pooled) r.copy(table = new InMemoryKafkaTable(r.table), options = tuned.getOrElse(r.options))
          else tuned.map(o => r.copy(options = o)).getOrElse(r)
        }

      case w: WriteToStream if isKafkaTable(w.sink) =>
        w.copy(sink = new InMemoryKafkaTable(w.sink))

      case c: SaveIntoDataSourceCommand if c.dataSource.isInstanceOf[KafkaSourceProvider] =>
        if (InMemoryKafkaOptions.inMemory(c.options)) {
          c.copy(dataSource = InMemoryKafkaV1Write)
        } else {
          RealKafkaOptions.tuneWriteOptions(c.options, conf).map(o => c.copy(options = o)).getOrElse(c)
        }

      case l: LogicalRelation if l.relation.isInstanceOf[KafkaRelation] =>
        val kr = l.relation.asInstanceOf[KafkaRelation]
        InMemoryKafkaRelation.of(kr)
          .orElse(RealKafkaRelation.rewrite(kr, conf))
          .map(r => l.copy(relation = r))
          .getOrElse(l)
    }
  }
}
