package org.apache.spark.sql.kafka010.sparky

import org.apache.spark.sql.kafka010.{KafkaExceptions, KafkaOffsetRangeLimit, KafkaSourceProvider}

private[kafka010] object KafkaSparkCompat {
  def checkOffsetLimitValidity(starting: KafkaOffsetRangeLimit, ending: KafkaOffsetRangeLimit): Unit =
    KafkaSourceProvider.checkOffsetLimitValidity(starting, ending)

  def nullTopicInData(): Throwable =
    KafkaExceptions.nullTopicInData()
}
