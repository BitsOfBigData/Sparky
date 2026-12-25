package com.bitsofbigdata.sparky.verify.conformance;

import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.FilterFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.api.java.UDF2;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Java-side UDF/typed-op helpers (ported from the tiny PoC). Real Java sources compiled by
 * javac (invokedynamic lambdas) - this is the exact code shape a Java user writes:
 * {@code ds.map(myObject -> javaLogic, encoder)}.
 */
public final class JavaUdfOps {

  private JavaUdfOps() {}

  /** ds.map over java.lang.Long: Long -> "v-<x>" (Java MapFunction path). */
  public static MapFunction<Long, String> longToString() {
    return x -> "v-" + x;
  }

  /** ds.map producing a JavaBean (Person) from a Long id. */
  public static MapFunction<Long, Person> longToPerson(String prefix) {
    return id -> new Person(id, prefix + "-" + id);
  }

  /** ds.filter with a Java FilterFunction lambda. */
  public static FilterFunction<Long> even() {
    return x -> x % 2 == 0;
  }

  /** ds.flatMap: split "a,b,c" style strings. */
  public static FlatMapFunction<String, String> splitCsv() {
    return s -> {
      List<String> out = new ArrayList<>();
      for (String part : s.split(",")) out.add(part.trim());
      return out.iterator();
    };
  }

  /** ds.mapPartitions: per-partition aggregate "sum of index*value". */
  public static MapPartitionsFunction<Long, Long> partitionSum() {
    return it -> {
      List<Long> out = new ArrayList<>();
      long acc = 0L;
      while (it.hasNext()) acc += it.next();
      out.add(acc);
      return out.iterator();
    };
  }

  /** A Java UDF1 for spark.udf().register: Integer -> Integer (x + 1, null-safe). */
  public static UDF1<Integer, Integer> addOne() {
    return x -> x == null ? null : x + 1;
  }

  /** A Java UDF2 for spark.udf().register: (Long, String) -> String concat. */
  public static UDF2<Long, String, String> joinLabel() {
    return (id, label) -> (label == null ? "?" : label) + "#" + id;
  }

  /** A stateful JavaBean for Encoders.bean coverage. */
  public static final class Person {
    private long id;
    private String name;

    public Person() {}

    public Person(long id, String name) {
      this.id = id;
      this.name = name;
    }

    public long getId() {
      return id;
    }

    public void setId(long id) {
      this.id = id;
    }

    public String getName() {
      return name;
    }

    public void setName(String name) {
      this.name = name;
    }
  }

  /** Iterator wrapper helper for tests (mapPartitions over captured iterators). */
  public static Iterator<Long> single(Long value) {
    List<Long> one = new ArrayList<>();
    one.add(value);
    return one.iterator();
  }
}
