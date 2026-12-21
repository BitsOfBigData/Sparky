package com.bitsofbigdata.sparky.iceberg

import org.apache.iceberg.metrics.{MetricsReport, MetricsReporter}

/**
 * Lightweight no-op Iceberg [[MetricsReporter]]. Iceberg's default `LoggingMetricsReporter`
 * formats and logs a scan/commit metrics report on every query and commit; in unit tests this is
 * pure overhead.
 */
@com.bitsofbigdata.sparky.InternalApi
class NoOpMetricsReporter extends MetricsReporter {
  override def report(report: MetricsReport): Unit = ()
}
