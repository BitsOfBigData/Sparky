package org.apache.spark.sql.kafka010.sparky

import org.apache.spark.sql.kafka010.{KafkaOffsetRangeLimit, KafkaSourceProvider}

private[kafka010] object KafkaSparkCompat {
  def checkOffsetLimitValidity(starting: KafkaOffsetRangeLimit, ending: KafkaOffsetRangeLimit): Unit = ()

  def nullTopicInData(): Throwable =
    new NullPointerException(
      s"null topic present in the data. Use the ${KafkaSourceProvider.TOPIC_OPTION_KEY} option for setting a default topic.")
}
