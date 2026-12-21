package com.bitsofbigdata.sparky.testkit

/** Immutable policy for resources owned by one test. */
@com.bitsofbigdata.sparky.Experimental
final class Cleanup private (
    val stopStructuredStreamingQueries: Boolean,
    val cancelSparkJobs: Boolean,
    val deleteTables: Boolean,
    val deleteSchemas: Boolean,
    val deleteTopics: Boolean,
    val deleteConsumerGroups: Boolean,
    val deleteTestDirectory: Boolean,
    val keepOnFailure: Boolean)

@com.bitsofbigdata.sparky.Experimental
object Cleanup {
  def builder(): Builder = new Builder
  def defaults(): Cleanup = builder().build()
  def keepDataOnFailure(): Cleanup = builder().keepDataOnFailure(true).build()
  def keepData(): Cleanup = builder().deleteTables(false).deleteSchemas(false)
    .deleteTopics(false).deleteConsumerGroups(false).deleteTestDirectory(false).build()

  @com.bitsofbigdata.sparky.Experimental
  final class Builder private[Cleanup] () {
    private var streams, jobs, tables, schemas, topics, groups, directory = true
    private var retain = false
    def stopStructuredStreamingQueries(value: Boolean): Builder = { streams = value; this }
    def cancelSparkJobs(value: Boolean): Builder = { jobs = value; this }
    def deleteTables(value: Boolean): Builder = { tables = value; this }
    def deleteSchemas(value: Boolean): Builder = { schemas = value; this }
    def deleteTopics(value: Boolean): Builder = { topics = value; this }
    def deleteConsumerGroups(value: Boolean): Builder = { groups = value; this }
    def deleteTestDirectory(value: Boolean): Builder = { directory = value; this }
    def keepDataOnFailure(value: Boolean): Builder = { retain = value; this }
    def build(): Cleanup = new Cleanup(streams, jobs, tables, schemas, topics, groups, directory, retain)
  }
}
