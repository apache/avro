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
using System.IO;
using System.Linq;
using System.Reflection;
using Avro.IO;
using Avro.Reflect;
using Avro.Specific;
using NUnit.Framework;

namespace Avro.Test.AvroGen
{
    [TestFixture]
    class AvroGenPascalPropertiesTests
    {
        private const string OrderSchema = @"
{
    ""type"": ""record"", ""name"": ""Order"", ""namespace"": ""Shop.Model"",
    ""fields"": [
        { ""name"": ""order_id"", ""type"": ""long"" },
        { ""name"": ""customerName"", ""type"": ""string"" },
        { ""name"": ""class"", ""type"": ""string"" },
        { ""name"": ""Total"", ""type"": ""int"" }
    ]
}";

        private static Assembly Generate(string flag, string text, bool pascal = true)
        {
            string outputDir = AvroGenHelper.CreateEmptyTemporaryFolder(out string uniqueId);
            try
            {
                string inputFile = Path.Combine(outputDir, "input.json");
                System.IO.File.WriteAllText(inputFile, text);

                string[] args = { flag, inputFile, outputDir };
                AvroGenToolResult result = AvroGenHelper.RunAvroGenTool(
                    pascal ? args.Append("--pascal-properties").ToArray() : args);
                Assert.That(result.ExitCode, Is.EqualTo(0), string.Join("\n", result.StdErr));

                return AvroGenHelper.CompileCSharpFilesAndCheckTypes(outputDir, uniqueId);
            }
            finally
            {
                Directory.Delete(outputDir, true);
            }
        }

        private static string[] PropertyNames(Type type)
        {
            return type.GetProperties(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
                .Select(p => p.Name)
                .Where(name => name != "Schema")
                .ToArray();
        }

        [Test]
        public void PropertiesKeepAvroNamesByDefault()
        {
            Type type = Generate("-s", OrderSchema, false).GetType("Shop.Model.Order");

            Assert.That(PropertyNames(type), Is.EquivalentTo(new[] { "order_id", "customerName", "class", "Total" }));
            Assert.That(type.GetProperty("order_id").GetCustomAttribute<AvroFieldAttribute>(), Is.Null);
        }

        [Test]
        public void PropertiesArePascalCase()
        {
            Type type = Generate("-s", OrderSchema).GetType("Shop.Model.Order");

            Assert.That(PropertyNames(type), Is.EquivalentTo(new[] { "OrderId", "CustomerName", "Class", "Total" }));
            Assert.That(type.GetProperty("OrderId").GetCustomAttribute<AvroFieldAttribute>().FieldName, Is.EqualTo("order_id"));
            Assert.That(type.GetProperty("Total").GetCustomAttribute<AvroFieldAttribute>(), Is.Null);

            // The schema is unchanged
            var record = (ISpecificRecord)Activator.CreateInstance(type);
            Assert.That(record.Schema, Is.EqualTo(Schema.Parse(OrderSchema)));
        }

        // Same name as the class
        [TestCase("record", "order", "order")]
        // Generated members
        [TestCase("record", "schema,get,put", "schema,get,put")]
        // Members of System.Object
        [TestCase("record", "get_type,to_string,equals", "get_type,to_string,equals")]
        // Same PascalCase name, in either order
        [TestCase("record", "order_id,orderId,other_id", "order_id,orderId,OtherId")]
        [TestCase("record", "OrderId,order_id", "OrderId,order_id")]
        // Not an identifier
        [TestCase("record", "_1st,_,__a", "_1st,_,A")]
        // Reserved words are still escaped when the Avro name is kept
        [TestCase("record", "class,class_", "class,class_")]
        // Members of System.Exception only matter for errors
        [TestCase("record", "message,stack_trace", "Message,StackTrace")]
        [TestCase("error", "message,stack_trace,error_code", "message,stack_trace,ErrorCode")]
        public void ConflictingPropertiesKeepAvroNames(string kind, string fields, string expected)
        {
            string fieldsJson = string.Join(",", fields.Split(',').Select(f => $@"{{ ""name"": ""{f}"", ""type"": ""string"" }}"));
            string schema = $@"{{ ""type"": ""{kind}"", ""name"": ""Order"", ""namespace"": ""Shop.Model"", ""fields"": [{fieldsJson}] }}";

            Type type = Generate("-s", schema).GetType("Shop.Model.Order");

            Assert.That(PropertyNames(type), Is.EquivalentTo(expected.Split(',')));
        }

        [Test]
        public void PropertyDoesNotHideNamespaceOfEnumDefault()
        {
            Type type = Generate("-s", @"
{
    ""type"": ""record"", ""name"": ""Order"", ""namespace"": ""Shop.Model"",
    ""fields"": [
        { ""name"": ""shop"", ""type"": ""string"" },
        { ""name"": ""order_state"", ""type"": { ""type"": ""enum"", ""name"": ""State"", ""symbols"": [ ""NEW"", ""DONE"" ], ""default"": ""DONE"" } }
    ]
}").GetType("Shop.Model.Order");

            Assert.That(PropertyNames(type), Is.EquivalentTo(new[] { "Shop", "OrderState" }));
            Assert.That(type.GetProperty("OrderState").GetValue(Activator.CreateInstance(type)).ToString(), Is.EqualTo("DONE"));
        }

        [Test]
        public void ProtocolRecordsArePascalCase()
        {
            Assembly assembly = Generate("-p", @"
{
    ""protocol"": ""Orders"", ""namespace"": ""Shop.Model"",
    ""types"": [ { ""type"": ""record"", ""name"": ""Order"", ""fields"": [ { ""name"": ""order_id"", ""type"": ""long"" } ] } ],
    ""messages"": { ""place_order"": { ""request"": [ { ""name"": ""new_order"", ""type"": ""Order"" } ], ""response"": ""long"" } }
}");

            Assert.That(PropertyNames(assembly.GetType("Shop.Model.Order")), Is.EquivalentTo(new[] { "OrderId" }));

            MethodInfo message = assembly.GetType("Shop.Model.Orders").GetMethod("place_order");
            Assert.That(message.GetParameters().Single().Name, Is.EqualTo("new_order"));
        }

        [Test]
        public void SpecificAndReflectRoundTrip([Values] bool reflectWrite, [Values] bool reflectRead)
        {
            // SpecificReader finds types by name in all loaded assemblies, so the name has to be unique
            string name = $"Order_{reflectWrite}_{reflectRead}";
            Type type = Generate("-s", OrderSchema.Replace("Order", name)).GetType($"Shop.Model.{name}");

            typeof(AvroGenPascalPropertiesTests)
                .GetMethod(nameof(RoundTrip), BindingFlags.NonPublic | BindingFlags.Static)
                .MakeGenericMethod(type)
                .Invoke(null, new object[] { reflectWrite, reflectRead });
        }

        private static void RoundTrip<T>(bool reflectWrite, bool reflectRead) where T : class, ISpecificRecord, new()
        {
            var expected = new T();
            Schema schema = expected.Schema;
            typeof(T).GetProperty("OrderId").SetValue(expected, 42L);
            typeof(T).GetProperty("CustomerName").SetValue(expected, "name");
            typeof(T).GetProperty("Class").SetValue(expected, "first");
            typeof(T).GetProperty("Total").SetValue(expected, 7);

            using (var stream = new MemoryStream())
            {
                var encoder = new BinaryEncoder(stream);
                if (reflectWrite)
                {
                    new ReflectWriter<T>(schema).Write(expected, encoder);
                }
                else
                {
                    new SpecificWriter<T>(schema).Write(expected, encoder);
                }

                stream.Position = 0;
                var decoder = new BinaryDecoder(stream);
                T actual = reflectRead
                    ? new ReflectReader<T>(schema, schema).Read(null, decoder)
                    : new SpecificReader<T>(schema, schema).Read(null, decoder);

                foreach (PropertyInfo property in typeof(T).GetProperties())
                {
                    Assert.That(property.GetValue(actual), Is.EqualTo(property.GetValue(expected)), property.Name);
                }
            }
        }
    }
}
