/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
 
package org.apache.xtable.model.stat;

import lombok.Builder;
import lombok.Value;

import org.apache.xtable.model.schema.InternalField;

/**
 * Captures column level statistics for a field.
 *
 * <p>{@link #numNulls} and {@link #totalSize} are null when the source does not record them, so an
 * unknown value is not mistaken for zero.
 *
 * <p>{@link #range} should not be null. When the source has no min or max for the column, for
 * example when every value of the column in the file is null, set a range with null bounds ({@code
 * Range.vector(null, null)}) and the targets will leave the bounds out.
 *
 * @since 0.1
 */
@Value
@Builder(toBuilder = true)
public class ColumnStat {
  InternalField field;
  Range range;
  Long numNulls;
  long numValues;
  Long totalSize;
}
