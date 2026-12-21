package org.apache.spark.sql.kafka010.sparky


import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.streaming.{StreamingRelationV2, WriteToStream}
import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsWrite, Table, TableCapability}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, WriteBuilder}
import org.apache.spark.sql.execution.datasources.{LogicalRelation, SaveIntoDataSourceCommand}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.kafka010._
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/** Preserve Spark’s Kafka connector and apply the selected profile’s client options. */
private[kafka010] final class RealKafkaTable(delegate: Table) extends Table with SupportsRead with SupportsWrite {

  override def name(): String = delegate.name()

  @annotation.nowarn("cat=deprecation")
  override def schema(): StructType = delegate.schema()

  override def capabilities(): java.util.Set[TableCapability] = delegate.capabilities()

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
    {
      val conf = SQLConf.get
      val effective = RealKafkaOptions.tuneReadOptions(options, conf).getOrElse(options)
      if (RealKafkaOptions.pooledClientsEnabled(conf)) () => new PooledRealKafkaScan(effective, delegate)
      else delegate.asInstanceOf[SupportsRead].newScanBuilder(effective)
    }

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
    delegate.asInstanceOf[SupportsWrite].newWriteBuilder(RealKafkaOptions.tuneWriteInfo(info, SQLConf.get))
}

@com.bitsofbigdata.sparky.InternalApi
object RealKafkaRule extends Rule[LogicalPlan] {

  private def isKafkaTable(t: Table): Boolean = t.isInstanceOf[KafkaSourceProvider#KafkaTable]

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val conf = SQLConf.get
    plan.transformUpWithSubqueries {
      case r: StreamingRelationV2 if isKafkaTable(r.table) =>
        {
          val tuned = RealKafkaOptions.tuneReadOptions(r.extraOptions, conf)
          val pooled = RealKafkaOptions.pooledClientsEnabled(conf)
          if (pooled) r.copy(table = new RealKafkaTable(r.table), extraOptions = tuned.getOrElse(r.extraOptions))
          else tuned.map(o => r.copy(extraOptions = o)).getOrElse(r)
        }

      case r: DataSourceV2Relation if isKafkaTable(r.table) =>
        {
          val tuned = RealKafkaOptions.tuneReadOptions(r.options, conf)
          val pooled = RealKafkaOptions.pooledClientsEnabled(conf)
          if (pooled) r.copy(table = new RealKafkaTable(r.table), options = tuned.getOrElse(r.options))
          else tuned.map(o => r.copy(options = o)).getOrElse(r)
        }

      case w: WriteToStream if isKafkaTable(w.sink) =>
        w.copy(sink = new RealKafkaTable(w.sink))

      case c: SaveIntoDataSourceCommand if c.dataSource.isInstanceOf[KafkaSourceProvider] =>
        {
          RealKafkaOptions.tuneWriteOptions(c.options, conf).map(o => c.copy(options = o)).getOrElse(c)
        }

      case l: LogicalRelation if l.relation.isInstanceOf[KafkaRelation] =>
        val kr = l.relation.asInstanceOf[KafkaRelation]
        RealKafkaRelation.rewrite(kr, conf)
          .map(r => l.copy(relation = r))
          .getOrElse(l)
    }
  }
}
