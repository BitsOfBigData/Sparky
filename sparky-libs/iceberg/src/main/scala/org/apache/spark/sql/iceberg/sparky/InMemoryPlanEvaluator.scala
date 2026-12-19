package org.apache.spark.sql.iceberg.sparky

import scala.collection.mutable

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  And,
  Attribute,
  AttributeSet,
  BindReferences,
  EqualTo,
  Expression,
  GenericInternalRow,
  InputFileName,
  InterpretedMutableProjection,
  InterpretedUnsafeProjection,
  JoinedRow,
  Literal,
  Predicate,
  PredicateHelper,
  SparkPartitionID,
  SubqueryExpression,
  UnsafeRow
}
import org.apache.spark.sql.catalyst.plans.{FullOuter, Inner, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Filter,
  Join,
  LocalRelation,
  LogicalPlan,
  MergeRows,
  Project,
  SubqueryAlias,
  View
}
import org.apache.spark.sql.sparky.SparkSessionCompat
import org.apache.spark.sql.types.{
  BinaryType,
  BooleanType,
  ByteType,
  DateType,
  IntegerType,
  LongType,
  ShortType,
  StringType,
  TimestampNTZType,
  TimestampType
}

/**
 * Direct driver-side evaluator for small-table Catalyst plans (`LocalRelation`, `Project`,
 * `Filter`, `Inner`/`Outer` `Join`, `MergeRows`), bypassing Spark's Optimizer, Planner,
 * `SortMergeJoinExec`, and Spark job submission. Falls back cleanly to Spark's own
 * `Dataset.ofRows(...).executeCollect()` for any operator or expression it does not handle
 * directly (e.g. aggregates, windows, subqueries, complex joins).
 */
private[sparky] object InMemoryPlanEvaluator extends PredicateHelper {

  def eval(spark: SparkSession, plan: LogicalPlan): IndexedSeq[InternalRow] =
    tryEval(plan).getOrElse {
      SparkSessionCompat.datasetOfRows(spark, plan).queryExecution.executedPlan.executeCollect().toIndexedSeq
    }

  private def tryEval(plan: LogicalPlan): Option[IndexedSeq[InternalRow]] = plan match {
    case SubqueryAlias(_, child) => tryEval(child)
    case v: View                 => tryEval(v.child)

    case lr: LocalRelation =>
      Some(lr.data.toIndexedSeq)

    case Filter(cond, child) if !hasSubquery(cond) =>
      tryEval(child).map { rows =>
        val pred = compilePredicate(cond, child.output)
        rows.filter(pred)
      }

    case Project(projectList, child) if !projectList.exists(hasSubquery) =>
      tryEval(child).map { rows =>
        val proj = compileProjection(projectList, child.output)
        rows.map(r => proj(r).copy())
      }

    case Join(left, right, joinType @ (Inner | LeftOuter | RightOuter | FullOuter), condOpt, _)
        if !condOpt.exists(hasSubquery) =>
      for {
        lRows <- tryEval(left)
        rRows <- tryEval(right)
      } yield evalJoin(left.output, lRows, right.output, rRows, joinType, condOpt)

    case mr @ MergeRows(isSrcPresent, isTgtPresent, matched, notMatched, notMatchedBySource, checkCard, _, child)
        if !hasSubquery(isSrcPresent) && !hasSubquery(isTgtPresent) &&
           !(matched ++ notMatched ++ notMatchedBySource).exists(i => hasSubquery(i.condition) || i.outputs.exists(_.exists(hasSubquery))) =>
      tryEval(child).map { rows =>
        evalMergeRows(mr, child.output, rows)
      }

    case _ => None
  }

  private def hasSubquery(e: Expression): Boolean =
    e.exists {
      case _: SubqueryExpression | _: InputFileName | _: SparkPartitionID => true
      case _ => false
    }

  private def compilePredicate(expr: Expression, attrs: Seq[Attribute]): InternalRow => Boolean =
    expr match {
      case Literal.TrueLiteral  => _ => true
      case Literal.FalseLiteral => _ => false
      case _ =>
        val bound = BindReferences.bindReference(expr, attrs)
        val p = Predicate.createInterpreted(bound)
        p.initialize(0)
        row => p.eval(row)
    }

  private def compileProjection(exprs: Seq[Expression], attrs: Seq[Attribute]): InternalRow => InternalRow = {
    val bound = exprs.map(e => BindReferences.bindReference(e, attrs))
    val p = new InterpretedMutableProjection(bound)
    p.initialize(0)
    row => p(row)
  }

  private def evalJoin(
      leftAttrs: Seq[Attribute],
      leftRows: IndexedSeq[InternalRow],
      rightAttrs: Seq[Attribute],
      rightRows: IndexedSeq[InternalRow],
      joinType: org.apache.spark.sql.catalyst.plans.JoinType,
      condOpt: Option[Expression]): IndexedSeq[InternalRow] = {
    val nullLeft = new GenericInternalRow(leftAttrs.size)
    val nullRight = new GenericInternalRow(rightAttrs.size)
    val joinedAttrs = leftAttrs ++ rightAttrs
    val joined = new JoinedRow
    val out = mutable.ArrayBuffer.empty[InternalRow]

    val (leftKeys, rightKeys, residualOpt) = condOpt match {
      case Some(cond) => equiJoinKeys(cond, leftAttrs, rightAttrs)
      case None       => (Nil, Nil, None)
    }
    val residualPred: InternalRow => Boolean = residualOpt match {
      case Some(r) => compilePredicate(r, joinedAttrs)
      case None    => _ => true
    }

    val emitUnmatchedLeft = joinType == LeftOuter || joinType == FullOuter
    val emitUnmatchedRight = joinType == RightOuter || joinType == FullOuter
    val rightMatched = if (emitUnmatchedRight) new Array[Boolean](rightRows.length) else null

    if (leftKeys.nonEmpty) {
      val lKeyProj = InterpretedUnsafeProjection.createProjection(leftKeys.map(BindReferences.bindReference(_, leftAttrs)))
      val rKeyProj = InterpretedUnsafeProjection.createProjection(rightKeys.map(BindReferences.bindReference(_, rightAttrs)))
      lKeyProj.initialize(0)
      rKeyProj.initialize(0)

      val rightByKey = mutable.HashMap.empty[UnsafeRow, mutable.ArrayBuffer[Int]]
      var rIdx = 0
      while (rIdx < rightRows.length) {
        val k = rKeyProj(rightRows(rIdx))
        if (!k.anyNull) rightByKey.getOrElseUpdate(k.copy(), mutable.ArrayBuffer.empty[Int]) += rIdx
        rIdx += 1
      }

      var lIdx = 0
      while (lIdx < leftRows.length) {
        val lRow = leftRows(lIdx)
        val k = lKeyProj(lRow)
        var matchedAny = false
        if (!k.anyNull) {
          rightByKey.get(k).foreach { rIndices =>
            var j = 0
            while (j < rIndices.length) {
              val ri = rIndices(j)
              val pair = joined(lRow, rightRows(ri))
              if (residualPred(pair)) {
                out += pair.copy()
                matchedAny = true
                if (rightMatched != null) rightMatched(ri) = true
              }
              j += 1
            }
          }
        }
        if (!matchedAny && emitUnmatchedLeft) {
          out += joined(lRow, nullRight).copy()
        }
        lIdx += 1
      }
    } else {
      val fullPred: InternalRow => Boolean = condOpt.map(compilePredicate(_, joinedAttrs)).getOrElse(_ => true)
      var lIdx = 0
      while (lIdx < leftRows.length) {
        val lRow = leftRows(lIdx)
        var matchedAny = false
        var rIdx = 0
        while (rIdx < rightRows.length) {
          val pair = joined(lRow, rightRows(rIdx))
          if (fullPred(pair)) {
            out += pair.copy()
            matchedAny = true
            if (rightMatched != null) rightMatched(rIdx) = true
          }
          rIdx += 1
        }
        if (!matchedAny && emitUnmatchedLeft) {
          out += joined(lRow, nullRight).copy()
        }
        lIdx += 1
      }
    }

    if (emitUnmatchedRight) {
      var rIdx = 0
      while (rIdx < rightRows.length) {
        if (!rightMatched(rIdx)) {
          out += joined(nullLeft, rightRows(rIdx)).copy()
        }
        rIdx += 1
      }
    }
    out.toIndexedSeq
  }

  private sealed trait CompiledInstr {
    def cond: InternalRow => Boolean
  }
  private final case class CompiledKeep(cond: InternalRow => Boolean, proj: InternalRow => InternalRow) extends CompiledInstr
  private final case class CompiledDiscard(cond: InternalRow => Boolean) extends CompiledInstr
  private final case class CompiledSplit(
      cond: InternalRow => Boolean,
      proj1: InternalRow => InternalRow,
      proj2: InternalRow => InternalRow) extends CompiledInstr

  private def evalMergeRows(
      mr: MergeRows,
      attrs: Seq[Attribute],
      rows: IndexedSeq[InternalRow]): IndexedSeq[InternalRow] = {
    val isSrc = compilePredicate(mr.isSourceRowPresent, attrs)
    val isTgt = compilePredicate(mr.isTargetRowPresent, attrs)

    def compileInstrs(instrs: Seq[MergeRows.Instruction]): Array[CompiledInstr] =
      instrs.map {
        case k: MergeRows.Keep =>
          CompiledKeep(compilePredicate(k.condition, attrs), compileProjection(k.output, attrs))
        case MergeRows.Discard(c) =>
          CompiledDiscard(compilePredicate(c, attrs))
        case MergeRows.Split(c, out1, out2) =>
          CompiledSplit(compilePredicate(c, attrs), compileProjection(out1, attrs), compileProjection(out2, attrs))
      }.toArray

    val matched = compileInstrs(mr.matchedInstructions)
    val notMatched = compileInstrs(mr.notMatchedInstructions)
    val notMatchedBySource = compileInstrs(mr.notMatchedBySourceInstructions)

    val rowIdOrdinal =
      if (mr.checkCardinality) attrs.indexWhere(_.name == MergeRows.ROW_ID)
      else -1
    val seenMatchedRowIds = if (rowIdOrdinal >= 0) mutable.HashSet.empty[Long] else null

    val out = mutable.ArrayBuffer.empty[InternalRow]
    def applyFirst(instrs: Array[CompiledInstr], row: InternalRow, checkCard: Boolean): Unit = {
      var i = 0
      while (i < instrs.length) {
        val inst = instrs(i)
        if (inst.cond(row)) {
          if (checkCard && seenMatchedRowIds != null && !row.isNullAt(rowIdOrdinal)) {
            val rid = row.getLong(rowIdOrdinal)
            if (!seenMatchedRowIds.add(rid)) {
              throw QueryExecutionErrors.mergeCardinalityViolationError()
            }
          }
          inst match {
            case CompiledKeep(_, p)       => out += p(row).copy()
            case CompiledDiscard(_)       => ()
            case CompiledSplit(_, p1, p2) => out += p1(row).copy(); out += p2(row).copy()
          }
          return
        }
        i += 1
      }
    }

    var idx = 0
    while (idx < rows.length) {
      val row = rows(idx)
      val src = isSrc(row)
      val tgt = isTgt(row)
      if (tgt && src) applyFirst(matched, row, checkCard = true)
      else if (src)   applyFirst(notMatched, row, checkCard = false)
      else if (tgt)   applyFirst(notMatchedBySource, row, checkCard = false)
      idx += 1
    }
    out.toIndexedSeq
  }

  private def equiJoinKeys(
      condition: Expression,
      leftAttrs: Seq[Attribute],
      rightAttrs: Seq[Attribute]): (Seq[Expression], Seq[Expression], Option[Expression]) = {
    val lSet = AttributeSet(leftAttrs)
    val rSet = AttributeSet(rightAttrs)
    def hashable(e: Expression): Boolean = e.dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType |
           TimestampType | TimestampNTZType | BinaryType => true
      case st: StringType => SparkSessionCompat.supportsBinaryEquality(st)
      case _ => false
    }
    val keys = mutable.ArrayBuffer.empty[(Expression, Expression)]
    val rest = mutable.ArrayBuffer.empty[Expression]
    splitConjunctivePredicates(condition).foreach {
      case EqualTo(l, r) if hashable(l) && l.dataType == r.dataType && l.deterministic && r.deterministic &&
          l.references.nonEmpty && r.references.nonEmpty &&
          l.references.subsetOf(lSet) && r.references.subsetOf(rSet) =>
        keys += (l -> r)
      case EqualTo(l, r) if hashable(l) && l.dataType == r.dataType && l.deterministic && r.deterministic &&
          l.references.nonEmpty && r.references.nonEmpty &&
          l.references.subsetOf(rSet) && r.references.subsetOf(lSet) =>
        keys += (r -> l)
      case other =>
        rest += other
    }
    (keys.map(_._1).toSeq, keys.map(_._2).toSeq, rest.reduceLeftOption(And))
  }
}
