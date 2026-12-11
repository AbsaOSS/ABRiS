/*
 * Copyright 2024 ABSA Group Limited
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package za.co.absa.abris.utils

import org.apache.spark.sql.Column
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.classic.AbrisColumnBridge

/**
 * Column <-> Expression conversions for Spark 4, where `column.expr` and `new Column(expr)`
 * are gone.
 */
object SparkColumnCompat {

  /** Convert a Column to a Catalyst Expression. Replaces `column.expr`. */
  lazy val col2expr: Column => Expression = AbrisColumnBridge.expression

  /** Convert a Catalyst Expression to a Column. Replaces `new Column(expr)`. */
  lazy val expr2col: Expression => Column = AbrisColumnBridge.column
}
