package org.apache.spark.sql.kafka010.sparky

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.streaming.{StreamingRelationV2, WriteToStream}
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsWrite, Table, TableCapability}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, SupportsTruncate, Write, WriteBuilder}
import org.apache.spark.sql.execution.datasources.{LogicalRelation, SaveIntoDataSourceCommand}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.connector.SupportsStreamingUpdateAsAppend
import org.apache.spark.sql.kafka010._
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Spark's `KafkaTable` with reads and writes on the in-memory broker when the options'
 * `kafka.bootstrap.servers` name one; any other address goes to Spark's table unchanged.
 */
private[kafka010] final class InMemoryKafkaTable(delegate: Table) extends Table with SupportsRead with SupportsWrite {

  override def name(): String = delegate.name()

  @annotation.nowarn("cat=deprecation")
  override def schema(): StructType = delegate.schema()

  override def capabilities(): java.util.Set[TableCapability] = delegate.capabilities()

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    if (InMemoryKafkaOptions.inMemory(options)) () => new InMemoryKafkaScan(options)
    else delegate.asInstanceOf[SupportsRead].newScanBuilder(options)

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
    if (!InMemoryKafkaOptions.inMemory(info.options)) delegate.asInstanceOf[SupportsWrite].newWriteBuilder(info)
    else new WriteBuilder with SupportsTruncate with SupportsStreamingUpdateAsAppend {
      private val params = CaseInsensitiveMap(info.options.asScala.toMap)
      private val topic = params.get(KafkaSourceProvider.TOPIC_OPTION_KEY).map(_.trim)
      override def build(): Write = {
        KafkaWriter.validateQuery(org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes(info.schema()), topic)
        InMemoryKafkaWrite(topic, KafkaSourceProvider.kafkaParamsForProducer(params), info.schema())
      }
      override def truncate(): WriteBuilder = this
    }
}

/**
 * Puts Spark's `format("kafka")` on the in-memory broker when `kafka.bootstrap.servers` names one
 * (`sparkykafka://...`), for the plans Spark builds:
 *
 *  - streaming read (`StreamingRelationV2` with Spark's `KafkaTable`) and V2 batch read;
 *  - streaming write (`WriteToStream`): the plan has no options, so the table is wrapped and decides
 *    when the write is built (real addresses go to Spark's table);
 *  - batch write (`SaveIntoDataSourceCommand`, Spark's default V1 path for Kafka);
 *  - batch read (`LogicalRelation` of Spark's `KafkaRelation`, V1).
 *
 * Offsets, limits, `AvailableNow` and checkpoints stay Spark's code; only fetching and sending
 * records are replaced. Real Kafka addresses are left alone.
 */
object InMemoryKafkaRule extends Rule[LogicalPlan] {

  private def isKafkaTable(t: Table): Boolean = t.isInstanceOf[KafkaSourceProvider#KafkaTable]

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithSubqueries {
    case r: StreamingRelationV2 if isKafkaTable(r.table) && InMemoryKafkaOptions.inMemory(r.extraOptions) =>
      r.copy(table = new InMemoryKafkaTable(r.table))
    case r: DataSourceV2Relation if isKafkaTable(r.table) && InMemoryKafkaOptions.inMemory(r.options) =>
      r.copy(table = new InMemoryKafkaTable(r.table))
    case w: WriteToStream if isKafkaTable(w.sink) =>
      w.copy(sink = new InMemoryKafkaTable(w.sink))
    case c: SaveIntoDataSourceCommand if c.dataSource.isInstanceOf[KafkaSourceProvider] && InMemoryKafkaOptions.inMemory(c.options) =>
      c.copy(dataSource = InMemoryKafkaV1Write)
    case l: LogicalRelation if l.relation.isInstanceOf[KafkaRelation] =>
      InMemoryKafkaRelation.of(l.relation.asInstanceOf[KafkaRelation]).map(r => l.copy(relation = r)).getOrElse(l)
  }
}
