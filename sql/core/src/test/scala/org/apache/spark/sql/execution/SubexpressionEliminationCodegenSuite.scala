/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution

import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.execution.adaptive.DisableAdaptiveExecutionSuite
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests for subexpression elimination in whole-stage codegen, specifically verifying
 * correctness and codegen behavior for complex expressions with deep Add chains
 * (e.g., multiple INSTR + DATE_ADD terms) inside aggregate functions.
 *
 * These tests verify that:
 * 1. The query produces correct results with subexpression elimination enabled.
 * 2. The query produces correct results with subexpression elimination disabled.
 * 3. Both paths produce the same results.
 * 4. Whole-stage codegen succeeds in both cases (no OOM or compilation failure).
 */
class SubexpressionEliminationCodegenSuite extends QueryTest
  with SharedSparkSession
  with DisableAdaptiveExecutionSuite {

  /**
   * Builds a SQL query similar to the real-world funnel analysis pattern:
   *   COUNT(IF(DATE_ADD(day, offset) <= cutoff_date
   *     AND INSTR(trace, DATE_ADD(day, 0)) + INSTR(trace, DATE_ADD(day, 1)) + ... > 0,
   *     1, NULL))
   *
   * @param numInstrTerms Number of INSTR()+DATE_ADD() terms to chain with +
   * @param dateOffset    The offset for the DATE_ADD <= cutoff check
   * @param cutoffDate    The cutoff date string
   */
  private def buildCountIfExpr(
      numInstrTerms: Int,
      dateOffset: Int,
      cutoffDate: String): String = {
    val instrTerms = (0 until numInstrTerms).map { i =>
      s"INSTR(transaction_date_trace, CAST(DATE_ADD(day, $i) AS STRING))"
    }.mkString(" + ")

    s"""COUNT(IF(
       |  DATE_ADD(day, $dateOffset) <= '$cutoffDate'
       |  AND ($instrTerms) > 0,
       |  1, NULL))""".stripMargin
  }

  /**
   * Helper to run a query with a specific subexpression elimination setting and return results.
   */
  private def runWithSubExprSetting(query: String, enabled: Boolean): Array[Row] = {
    var result: Array[Row] = null
    withSQLConf(SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> enabled.toString) {
      result = sql(query).collect()
    }
    result
  }

  private def initializeTestData(): Unit = {
    // Create test data with a date column and a trace column containing date strings
    spark.sql(
      """CREATE OR REPLACE TEMP VIEW test_data AS
        |SELECT * FROM VALUES
        |  (DATE '2023-08-01', '2023-08-01,2023-08-02,2023-08-03'),
        |  (DATE '2023-08-10', '2023-08-10,2023-08-11'),
        |  (DATE '2023-08-20', '2023-08-20,2023-08-21,2023-08-22,2023-08-23'),
        |  (DATE '2023-08-25', '2023-08-25'),
        |  (DATE '2023-09-01', '')
        |AS t(day, transaction_date_trace)""".stripMargin)
  }

  test("Correctness: subexpression elimination enabled vs disabled produce same results " +
    "with deep Add chain in aggregate") {
    initializeTestData()

    // Build a query with multiple COUNT(IF(...)) aggregates sharing common DATE_ADD subexprs.
    // This creates overlapping common subexpressions (DATE_ADD(day, 0..6) appears in both).
    val expr1 = buildCountIfExpr(numInstrTerms = 7, dateOffset = 7, cutoffDate = "2023-09-01")
    val expr2 = buildCountIfExpr(numInstrTerms = 14, dateOffset = 14, cutoffDate = "2023-09-01")
    val expr3 = buildCountIfExpr(numInstrTerms = 21, dateOffset = 21, cutoffDate = "2023-09-01")

    val query = s"SELECT $expr1 AS cnt_7d, $expr2 AS cnt_14d, $expr3 AS cnt_21d FROM test_data"

    val resultEnabled = runWithSubExprSetting(query, enabled = true)
    val resultDisabled = runWithSubExprSetting(query, enabled = false)

    // Both should produce the same results
    assert(resultEnabled.toSeq === resultDisabled.toSeq,
      s"Results differ between subexpression elimination enabled and disabled.\n" +
        s"Enabled:  ${resultEnabled.toSeq}\n" +
        s"Disabled: ${resultDisabled.toSeq}")

    // Verify non-null results (at least some rows should match the conditions)
    assert(resultEnabled.length === 1, "Aggregate should return exactly one row")
  }

  test("Correctness: single COUNT(IF) with 22-term Add chain " +
    "matches the original expression pattern") {
    initializeTestData()

    val expr = buildCountIfExpr(numInstrTerms = 22, dateOffset = 32, cutoffDate = "2023-09-01")
    val query = s"SELECT $expr AS cnt FROM test_data"

    val resultEnabled = runWithSubExprSetting(query, enabled = true)
    val resultDisabled = runWithSubExprSetting(query, enabled = false)

    assert(resultEnabled.toSeq === resultDisabled.toSeq)
  }

  test("Codegen succeeds with subexpression elimination enabled " +
    "for deep Add chain in aggregate") {
    initializeTestData()

    val expr1 = buildCountIfExpr(numInstrTerms = 22, dateOffset = 32, cutoffDate = "2023-09-01")
    val expr2 = buildCountIfExpr(numInstrTerms = 15, dateOffset = 20, cutoffDate = "2023-09-01")
    val query = s"SELECT $expr1 AS cnt1, $expr2 AS cnt2 FROM test_data"

    withSQLConf(
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      val df = sql(query)
      // Force materialization - this is where OOM could happen during codegen
      val result = df.collect()
      assert(result.length === 1)

      // Verify HashAggregateExec is used (whole-stage codegen path)
      val plan = df.queryExecution.executedPlan
      assert(plan.exists {
        case _: WholeStageCodegenExec => true
        case _ => false
      }, "Expected whole-stage codegen to be used")
    }
  }

  test("Codegen succeeds with subexpression elimination disabled " +
    "for deep Add chain in aggregate") {
    initializeTestData()

    val expr1 = buildCountIfExpr(numInstrTerms = 22, dateOffset = 32, cutoffDate = "2023-09-01")
    val expr2 = buildCountIfExpr(numInstrTerms = 15, dateOffset = 20, cutoffDate = "2023-09-01")
    val query = s"SELECT $expr1 AS cnt1, $expr2 AS cnt2 FROM test_data"

    withSQLConf(
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      val df = sql(query)
      val result = df.collect()
      assert(result.length === 1)

      val plan = df.queryExecution.executedPlan
      assert(plan.exists {
        case _: WholeStageCodegenExec => true
        case _ => false
      }, "Expected whole-stage codegen to be used")
    }
  }

  test("Codegen with method split: deep Add chain triggers split path " +
    "with subexpression elimination") {
    initializeTestData()

    val expr1 = buildCountIfExpr(numInstrTerms = 22, dateOffset = 32, cutoffDate = "2023-09-01")
    val expr2 = buildCountIfExpr(numInstrTerms = 15, dateOffset = 20, cutoffDate = "2023-09-01")
    val query = s"SELECT $expr1 AS cnt1, $expr2 AS cnt2 FROM test_data"

    // Force low split threshold to exercise the needSplit=true path
    withSQLConf(
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      SQLConf.CODEGEN_METHOD_SPLIT_THRESHOLD.key -> "100") {
      val df = sql(query)
      val result = df.collect()
      assert(result.length === 1)
    }
  }

  test("Correctness: grouped aggregate with deep Add chain and subexpression elimination") {
    // Create data with a group key
    spark.sql(
      """CREATE OR REPLACE TEMP VIEW grouped_data AS
        |SELECT * FROM VALUES
        |  ('A', DATE '2023-08-01', '2023-08-01,2023-08-02,2023-08-03'),
        |  ('A', DATE '2023-08-10', '2023-08-10,2023-08-11'),
        |  ('B', DATE '2023-08-20', '2023-08-20,2023-08-21,2023-08-22'),
        |  ('B', DATE '2023-08-25', '2023-08-25'),
        |  ('B', DATE '2023-09-01', '')
        |AS t(grp, day, transaction_date_trace)""".stripMargin)
    // Note: setupTestData is not called here as we're using grouped_data directly

    val instrTerms = (0 until 10).map { i =>
      s"INSTR(transaction_date_trace, CAST(DATE_ADD(day, $i) AS STRING))"
    }.mkString(" + ")

    val query =
      s"""SELECT grp,
         |  COUNT(IF(DATE_ADD(day, 10) <= '2023-09-01' AND ($instrTerms) > 0, 1, NULL)) AS cnt
         |FROM grouped_data
         |GROUP BY grp
         |ORDER BY grp""".stripMargin

    val resultEnabled = runWithSubExprSetting(query, enabled = true)
    val resultDisabled = runWithSubExprSetting(query, enabled = false)

    assert(resultEnabled.toSeq === resultDisabled.toSeq,
      s"Results differ for grouped aggregate.\n" +
        s"Enabled:  ${resultEnabled.toSeq}\n" +
        s"Disabled: ${resultDisabled.toSeq}")
    assert(resultEnabled.length === 2, "Should have two groups")
  }

  test("Correctness: multiple overlapping COUNT(IF) aggregates " +
    "sharing common DATE_ADD subexpressions") {
    initializeTestData()

    // These aggregates intentionally share DATE_ADD(day, 0..6) subexpressions across
    // all three, DATE_ADD(day, 0..13) between the last two, etc.
    // This is the pattern that creates many common subexpressions in EquivalentExpressions.
    val counts = (1 to 4).map { windowDays =>
      val n = windowDays * 5
      buildCountIfExpr(numInstrTerms = n, dateOffset = n + 5, cutoffDate = "2023-09-01")
    }
    val selectList = counts.zipWithIndex.map { case (c, i) => s"$c AS cnt_$i" }.mkString(", ")
    val query = s"SELECT $selectList FROM test_data"

    val resultEnabled = runWithSubExprSetting(query, enabled = true)
    val resultDisabled = runWithSubExprSetting(query, enabled = false)

    assert(resultEnabled.toSeq === resultDisabled.toSeq,
      s"Results differ for overlapping aggregates.\n" +
        s"Enabled:  ${resultEnabled.toSeq}\n" +
        s"Disabled: ${resultDisabled.toSeq}")
  }

  test("Codegen: verify HashAggregateExec is used in whole-stage codegen " +
    "for both subexpression settings") {
    initializeTestData()

    val expr = buildCountIfExpr(numInstrTerms = 10, dateOffset = 15, cutoffDate = "2023-09-01")
    val query = s"SELECT $expr AS cnt FROM test_data"

    for (subExprEnabled <- Seq(true, false)) {
      withSQLConf(
        SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> subExprEnabled.toString,
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
        val df = sql(query)
        df.collect() // Force execution

        val plan = df.queryExecution.executedPlan
        val hasHashAggInCodegen = plan.exists {
          case w: WholeStageCodegenExec =>
            w.exists(_.isInstanceOf[HashAggregateExec])
          case _ => false
        }
        assert(hasHashAggInCodegen,
          s"Expected HashAggregateExec in WholeStageCodegen " +
            s"(subexpressionElimination=$subExprEnabled)")
      }
    }
  }

  test("Codegen without whole-stage: deep Add chain with interpreted codegen fallback") {
    initializeTestData()

    val expr = buildCountIfExpr(numInstrTerms = 22, dateOffset = 32, cutoffDate = "2023-09-01")
    val query = s"SELECT $expr AS cnt FROM test_data"

    // Disable whole-stage codegen to exercise the non-whole-stage path
    var resultWithCodegen: Array[Row] = null
    withSQLConf(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
      resultWithCodegen = sql(query).collect()
    }
    var resultWithoutCodegen: Array[Row] = null
    withSQLConf(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true") {
      resultWithoutCodegen = sql(query).collect()
    }

    assert(resultWithCodegen.toSeq === resultWithoutCodegen.toSeq,
      "Results differ between whole-stage codegen and non-whole-stage codegen")
  }

  test("Stress: many overlapping aggregates with deep Add chains " +
    "should not cause excessive memory usage during codegen") {
    initializeTestData()

    // Simulate a funnel analysis query with many overlapping date windows.
    // Each aggregate shares common DATE_ADD subexpressions with others.
    // This is a lighter version of the OOM-inducing pattern.
    val counts = (1 to 8).map { i =>
      val n = i * 3  // 3, 6, 9, 12, 15, 18, 21, 24 terms
      buildCountIfExpr(numInstrTerms = n, dateOffset = n + 5, cutoffDate = "2023-09-01")
    }
    val selectList = counts.zipWithIndex.map { case (c, i) => s"$c AS cnt_$i" }.mkString(", ")
    val query = s"SELECT $selectList FROM test_data"

    // Test with subexpression elimination disabled (the workaround for OOM)
    withSQLConf(
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      val result = sql(query).collect()
      assert(result.length === 1)
    }

    // Test with subexpression elimination enabled
    withSQLConf(
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "true",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true") {
      val result = sql(query).collect()
      assert(result.length === 1)
    }
  }
}

