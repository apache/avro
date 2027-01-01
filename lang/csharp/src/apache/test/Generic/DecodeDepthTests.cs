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
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Threading;
using Avro.Generic;
using Avro.IO;
using Avro.Reflect;
using Avro.Specific;
using NUnit.Framework;

namespace Avro.Test.Generic
{
    /// <summary>
    /// Nesting depth limit (AVRO-4338) on every reader. A stack overflow ends the
    /// process, so without the limit these tests end the test host instead of failing.
    /// </summary>
    [TestFixture]
    class DecodeDepthTests
    {
        private const string Node =
            "{\"type\":\"record\",\"name\":\"DepthNode\",\"namespace\":\"Avro.Test.Generic\",\"fields\":[" +
            "{\"name\":\"next\",\"type\":[\"null\",\"DepthNode\"]}]}";

        private const string ArrayTree =
            "{\"type\":\"record\",\"name\":\"DepthArrayTree\",\"namespace\":\"Avro.Test.Generic\",\"fields\":[" +
            "{\"name\":\"children\",\"type\":{\"type\":\"array\",\"items\":\"DepthArrayTree\"}}]}";

        private const string MapTree =
            "{\"type\":\"record\",\"name\":\"DepthMapTree\",\"namespace\":\"Avro.Test.Generic\",\"fields\":[" +
            "{\"name\":\"children\",\"type\":{\"type\":\"map\",\"values\":\"DepthMapTree\"}}]}";

        private static readonly string[] Schemas = { Node, ArrayTree, MapTree };

        private static readonly string[] Readers =
        {
            "GenericReader", "GenericDatumReader", "SpecificReader", "SpecificDatumReader", "ReflectReader"
        };

        // Every record of these schemas adds two levels: the record and the union, array or map in it.
        private const int MaxRecords = DecodeDepth.DefaultMaxDepth / 2;

        [Test]
        public void NestingUpToTheLimitIsRead(
            [ValueSource(nameof(Readers))] string reader, [ValueSource(nameof(Schemas))] string schemaText)
        {
            Schema schema = Schema.Parse(schemaText);

            Read(reader, schema, schema, Encode(schemaText, MaxRecords));
        }

        [Test]
        public void NestingBeyondTheLimitIsRefused(
            [ValueSource(nameof(Readers))] string reader, [ValueSource(nameof(Schemas))] string schemaText,
            [Values(MaxRecords + 1, 100000)] int records)
        {
            Schema schema = Schema.Parse(schemaText);

            AssertTooDeep(() => Read(reader, schema, schema, Encode(schemaText, records)));
        }

        [Test]
        public void RefusedValueDoesNotCountAgainstTheNextOne(
            [ValueSource(nameof(Readers))] string reader, [ValueSource(nameof(Schemas))] string schemaText)
        {
            Schema schema = Schema.Parse(schemaText);

            OnThread(() =>
            {
                AssertTooDeep(() => Read(reader, schema, schema, Decoder(Encode(schemaText, MaxRecords + 1))));
                Read(reader, schema, schema, Decoder(Encode(schemaText, MaxRecords)));
            });
        }

        [Test]
        public void SiblingsAreNotNested([ValueSource(nameof(Readers))] string reader)
        {
            Schema schema = Schema.Parse(ArrayTree);
            byte[] thousandChildren = new byte[] { 0xD0, 0x0F }.Concat(new byte[1001]).ToArray();

            Read(reader, schema, schema, thousandChildren);
        }

        [Test]
        public void SkippedFieldUpToTheLimitIsRead(
            [ValueSource(nameof(Readers))] string reader, [ValueSource(nameof(Schemas))] string schemaText)
        {
            // The enclosing record is one more level, so one record less fits.
            var result = Read(reader, WithExtraField(schemaText), Schema.Parse(DepthOrder.SchemaText),
                Encode(schemaText, MaxRecords - 1).Concat(new byte[] { 84 }).ToArray());

            Assert.AreEqual(42, GetId(result));
        }

        [Test]
        public void SkippedFieldBeyondTheLimitIsRefused(
            [ValueSource(nameof(Readers))] string reader, [ValueSource(nameof(Schemas))] string schemaText,
            [Values(MaxRecords, 100000)] int records)
        {
            AssertTooDeep(() => Read(reader, WithExtraField(schemaText), Schema.Parse(DepthOrder.SchemaText),
                Encode(schemaText, records).Concat(new byte[] { 84 }).ToArray()));
        }

        // Takes no data at all. The error passes a hundred records on its way out, so it must not
        // keep any stack for them.
        [Test]
        public void RecordThatContainsItselfIsRefused([ValueSource(nameof(Readers))] string reader)
        {
            Schema schema = Schema.Parse(Node.Replace("[\"null\",\"DepthNode\"]", "\"DepthNode\""));

            AssertTooDeep(() => Read(reader, schema, schema, new byte[0]));
        }

        [Test]
        public void TruncatedNestedValueNamesTheField(
            [Values("GenericReader", "SpecificReader", "ReflectReader")] string reader)
        {
            Schema schema = Schema.Parse(Node);
            byte[] truncated = Encode(Node, MaxRecords).Take(MaxRecords - 1).ToArray();

            var ex = Assert.Throws<AvroException>(() => Read(reader, schema, schema, truncated));

            Assert.That(ex.Message, Does.EndWith(" in field next in field next"));
            Assert.That(ex.InnerException, Is.InstanceOf<AvroException>());
        }

        [TestCase("250", 250)]
        [TestCase("1", 1)]
        [TestCase(null, DecodeDepth.DefaultMaxDepth)]
        [TestCase("", DecodeDepth.DefaultMaxDepth)]
        [TestCase("deep", DecodeDepth.DefaultMaxDepth)]
        [TestCase("0", DecodeDepth.DefaultMaxDepth)]
        [TestCase("-1", DecodeDepth.DefaultMaxDepth)]
        [TestCase("99999999999", DecodeDepth.DefaultMaxDepth)]
        public void LimitIsParsed(string value, int expected)
        {
            Assert.AreEqual(expected, DecodeDepth.ParseMaxDepth(value));
        }

        private static void AssertTooDeep(Action read)
        {
            var ex = Assert.Throws<AvroException>(read);
            Assert.That(ex.Message, Does.StartWith("Decode nesting depth exceeds the maximum allowed of 100"));
        }

        // Encodes the given number of records, each one nested in the one before.
        private static byte[] Encode(string schemaText, int records)
        {
            var stream = new MemoryStream();
            for (int i = 1; i < records; i++)
            {
                stream.WriteByte(2);        // second branch of the union, or a block with one item
                if (schemaText == MapTree)
                {
                    stream.WriteByte(0);    // empty key
                }
            }

            stream.WriteByte(0);            // first branch of the union (null), or no more blocks
            for (int i = 1; i < records && schemaText != Node; i++)
            {
                stream.WriteByte(0);        // no more blocks
            }

            return stream.ToArray();
        }

        // DepthOrder with a field in front that its reader does not know.
        private static Schema WithExtraField(string schemaText)
        {
            return Schema.Parse(DepthOrder.SchemaText.Replace(
                "\"fields\":[", "\"fields\":[{\"name\":\"extra\",\"type\":" + schemaText + "},"));
        }

        private static Decoder Decoder(byte[] data) => new BinaryDecoder(new MemoryStream(data));

        private static object Read(string reader, Schema writerSchema, Schema readerSchema, byte[] data)
        {
            object result = null;
            OnThread(() => result = Read(reader, writerSchema, readerSchema, Decoder(data)));
            return result;
        }

        // Runs on a 1.5 MB stack, the default on Windows, whatever the platform's own default is.
        private static void OnThread(Action action)
        {
            ExceptionDispatchInfo error = null;
            var thread = new Thread(
                () =>
                {
                    try
                    {
                        action();
                    }
                    catch (Exception ex)
                    {
                        error = ExceptionDispatchInfo.Capture(ex);
                    }
                },
                1536 * 1024);
            thread.Start();
            thread.Join();
            error?.Throw();
        }

        private static object Read(string reader, Schema writerSchema, Schema readerSchema, Decoder decoder)
        {
            switch (reader)
            {
                case "GenericReader":
                    return new GenericReader<GenericRecord>(writerSchema, readerSchema).Read(null, decoder);
                case "GenericDatumReader":
                    return new GenericDatumReader<GenericRecord>(writerSchema, readerSchema).Read(null, decoder);
                case "SpecificReader":
                    return new SpecificReader<ISpecificRecord>(writerSchema, readerSchema).Read(null, decoder);
                case "SpecificDatumReader":
                    return new SpecificDatumReader<ISpecificRecord>(writerSchema, readerSchema).Read(null, decoder);
                default:
                    switch (readerSchema.Name)
                    {
                        case nameof(DepthNode):
                            return new ReflectReader<DepthNode>(writerSchema, readerSchema).Read(decoder);
                        case nameof(DepthArrayTree):
                            return new ReflectReader<DepthArrayTree>(writerSchema, readerSchema).Read(decoder);
                        case nameof(DepthMapTree):
                            return new ReflectReader<DepthMapTree>(writerSchema, readerSchema).Read(decoder);
                        default:
                            return new ReflectReader<DepthOrder>(writerSchema, readerSchema).Read(decoder);
                    }
            }
        }

        private static object GetId(object record)
        {
            return record is GenericRecord generic ? generic["id"] : ((DepthOrder)record).id;
        }
    }

    public class DepthOrder : ISpecificRecord
    {
        internal const string SchemaText =
            "{\"type\":\"record\",\"name\":\"DepthOrder\",\"namespace\":\"Avro.Test.Generic\",\"fields\":[" +
            "{\"name\":\"id\",\"type\":\"int\"}]}";

        public int id { get; set; }

        public Schema Schema => Schema.Parse(SchemaText);

        public object Get(int fieldPos) => id;

        public void Put(int fieldPos, object fieldValue) => id = (int)fieldValue;
    }

    public class DepthNode : ISpecificRecord
    {
        public DepthNode next { get; set; }

        public Schema Schema => throw new NotSupportedException();

        public object Get(int fieldPos) => next;

        public void Put(int fieldPos, object fieldValue) => next = (DepthNode)fieldValue;
    }

    public class DepthArrayTree : ISpecificRecord
    {
        public IList<DepthArrayTree> children { get; set; }

        public Schema Schema => throw new NotSupportedException();

        public object Get(int fieldPos) => children;

        public void Put(int fieldPos, object fieldValue) => children = (IList<DepthArrayTree>)fieldValue;
    }

    public class DepthMapTree : ISpecificRecord
    {
        public Dictionary<string, DepthMapTree> children { get; set; }

        public Schema Schema => throw new NotSupportedException();

        public object Get(int fieldPos) => children;

        public void Put(int fieldPos, object fieldValue) => children = (Dictionary<string, DepthMapTree>)fieldValue;
    }
}
