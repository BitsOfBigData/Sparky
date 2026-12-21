package com.bitsofbigdata.sparky

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeGenerator, CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.types.{ArrayType, DataType, ObjectType}

/**
 * Works around a Spark 4.2 bug in interpreted deserializers (`spark.sql.codegen.factoryMode=NO_CODEGEN`,
 * part of Sparky's profiles): an `Array[T]` field with a non-primitive `T` (`Array[String]`,
 * `Array[CaseClass]`, ...) is deserialized as `Invoke(MapObjects(..), "array", ObjectType(T[]))`.
 * Generated code fills a `T[]`, but interpreted `MapObjects` fills an `Object[]`, so the object's
 * constructor fails with `argument type mismatch` (`EXPRESSION_DECODING_FAILED`): `Dataset.collect`
 * of such case classes, and `spark.catalog.listTables()` (its `Table` has a `String[]` namespace).
 *
 * The rule (post-hoc resolution, so it also rewrites the deserializer `Dataset` resolves for
 * `collect`) replaces such an `Invoke` by [[TypedArray]], which copies the elements into a `T[]`.
 */
@com.bitsofbigdata.sparky.InternalApi
object TypedArrayFix extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!SparkyConf.typedArrayFixEnabled(org.apache.spark.sql.internal.SQLConf.get)) plan
    else plan.transformAllExpressions {
      case i: Invoke if i.functionName == "array" && i.arguments.isEmpty && i.targetObject.resolved &&
          i.targetObject.dataType.isInstanceOf[ArrayType] && needsTypedArray(i.dataType) =>
        TypedArray(i.targetObject, i.dataType.asInstanceOf[ObjectType].cls)
    }

  private def needsTypedArray(dt: DataType): Boolean = dt match {
    case ObjectType(cls) => cls.isArray && !cls.getComponentType.isPrimitive && cls.getComponentType != classOf[Object]
    case _               => false
  }
}

/** `child.array` copied into an array of class `cls` (same elements, typed array). */
@com.bitsofbigdata.sparky.InternalApi
case class TypedArray(child: Expression, cls: Class[_]) extends UnaryExpression {

  override def dataType: DataType = ObjectType(cls)
  override def nullable: Boolean = child.nullable

  override def eval(input: InternalRow): Any = {
    val data = child.eval(input).asInstanceOf[ArrayData]
    if (data == null) null else TypedArray.toTypedArray(data, cls)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val c = child.genCode(ctx)
    val javaType = CodeGenerator.javaType(dataType)
    val clsRef = ctx.addReferenceObj("arrayClass", cls, classOf[Class[_]].getName)
    ev.copy(code = c.code + code"""
      boolean ${ev.isNull} = ${c.isNull};
      $javaType ${ev.value} = ${ev.isNull} ? null :
        ($javaType) ${TypedArray.getClass.getName}.MODULE$$.toTypedArray(${c.value}, $clsRef);
    """)
  }

  override protected def withNewChildInternal(newChild: Expression): TypedArray = copy(child = newChild)
}

@com.bitsofbigdata.sparky.InternalApi
object TypedArray {
  def toTypedArray(data: ArrayData, cls: Class[_]): AnyRef = {
    val elements = data.array.asInstanceOf[Array[AnyRef]]
    if ((elements.getClass eq cls) && elements.length == data.numElements()) elements
    else java.util.Arrays.copyOf[AnyRef, AnyRef](elements, data.numElements(), cls.asInstanceOf[Class[Array[AnyRef]]])
  }
}
