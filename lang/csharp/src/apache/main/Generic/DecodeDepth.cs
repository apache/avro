/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
using System;
using System.Globalization;

namespace Avro.Generic
{
    /// <summary>
    /// Bounds how deeply nested a value may be while it is decoded or skipped. A
    /// recursive schema (a linked list or a tree) lets a few bytes of input drive
    /// the readers into arbitrarily deep recursion, and a stack overflow cannot be
    /// caught in .NET: it ends the process. Every reader counts its descents into
    /// records, arrays, maps and unions here and fails with an
    /// <see cref="AvroException"/> once the limit is passed.
    /// </summary>
    internal static class DecodeDepth
    {
        /// <summary>
        /// Environment variable overriding the maximum nesting depth.
        /// </summary>
        internal const string MaxDepthVariable = "AVRO_MAX_DECODE_DEPTH";

        /// <summary>
        /// Default maximum nesting depth, the same as in Protocol Buffers.
        /// </summary>
        internal const int DefaultMaxDepth = 100;

        private static readonly int MaxDepth = ParseMaxDepth(Environment.GetEnvironmentVariable(MaxDepthVariable));

        // Per thread rather than per reader, because a reader may be shared among
        // threads, and because a reader called from within another one (a delegated
        // reader or a logical type) uses the same stack.
        [ThreadStatic]
        private static int depth;

        /// <summary>
        /// Parses the configured limit. Missing, invalid and non-positive values give the default.
        /// </summary>
        /// <param name="value">Value of the environment variable, may be null.</param>
        /// <returns>The maximum nesting depth to enforce.</returns>
        internal static int ParseMaxDepth(string value)
        {
            return int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out int limit) && limit > 0
                ? limit
                : DefaultMaxDepth;
        }

        /// <summary>
        /// Tells whether values of the given schema can contain other values and so count as a level.
        /// </summary>
        /// <param name="schema">Schema of the value.</param>
        /// <returns>True for records, arrays, maps and unions.</returns>
        internal static bool IsCounted(Schema schema)
        {
            switch (schema.Tag)
            {
                case Schema.Type.Record:
                case Schema.Type.Error:
                case Schema.Type.Array:
                case Schema.Type.Map:
                case Schema.Type.Union:
                    return true;
                default:
                    return false;
            }
        }

        /// <summary>
        /// Descends one level into a record, array, map or union. Dispose the
        /// returned value (via <c>using</c>) when leaving that level.
        /// </summary>
        /// <returns>A stateless value that ascends again when it is disposed.</returns>
        /// <exception cref="AvroException">The value is nested deeper than the limit.</exception>
        internal static Level Enter()
        {
            if (depth >= MaxDepth)
            {
                throw new AvroException(
                    $"Decode nesting depth exceeds the maximum allowed of {MaxDepth} (configure with the {MaxDepthVariable} environment variable)");
            }

            depth++;
            return default;
        }

        /// <summary>
        /// One level of nesting. A stateless struct, so <c>using</c> does not allocate.
        /// </summary>
        internal readonly struct Level : IDisposable
        {
            /// <inheritdoc/>
            public void Dispose()
            {
                depth--;
            }
        }
    }
}
