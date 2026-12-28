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
package org.apache.avro.specific;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;

import org.apache.avro.Conversions;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.util.Utf8;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestSpecificDatumReader {

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void respectSpecificRecordFieldConversions(boolean fastReader) throws IOException {
    Schema schema = TestRecordWithoutLogicalTypes.getClassSchema();
    ByteBuffer decimal = ByteBuffer.wrap(new byte[] { 123 });
    TestRecordWithoutLogicalTypes record = new TestRecordWithoutLogicalTypes(true, 1, 2L, 3f, 4d, null, 5, 6, 7L,
        decimal);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    new SpecificDatumWriter<TestRecordWithoutLogicalTypes>(schema).write(record, encoder);
    encoder.flush();

    SpecificData specific = new SpecificData();
    specific.setFastReaderEnabled(fastReader);
    specific.addLogicalTypeConversion(new Conversions.DecimalConversion());
    SpecificDatumReader<TestRecordWithoutLogicalTypes> reader = new SpecificDatumReader<>(schema, schema, specific);
    byte[] encoded = out.toByteArray();
    TestRecordWithoutLogicalTypes result = reader.read(null, DecoderFactory.get().binaryDecoder(encoded, null));
    Assertions.assertEquals(decimal, result.getDec());

    GenericData generic = new GenericData();
    generic.setFastReaderEnabled(fastReader);
    generic.addLogicalTypeConversion(new Conversions.DecimalConversion());
    GenericDatumReader<GenericRecord> genericReader = new GenericDatumReader<>(schema, schema, generic);
    GenericRecord converted = genericReader.read(null, DecoderFactory.get().binaryDecoder(encoded, null));
    Assertions.assertEquals(new BigDecimal("1.23"), converted.get("dec"));
  }

  @Test
  void readMyData() throws IOException {
    // Check that method newInstanceFromString from SpecificDatumReader extension is
    // called.
    final EncoderFactory e_factory = new EncoderFactory().configureBufferSize(30);
    final DecoderFactory factory = new DecoderFactory().configureDecoderBufferSize(30);

    final MyReader reader = new MyReader();
    reader.setExpected(Schema.create(Schema.Type.STRING));
    reader.setSchema(Schema.create(Schema.Type.STRING));

    final ByteArrayOutputStream out = new ByteArrayOutputStream(30);
    final BinaryEncoder encoder = e_factory.binaryEncoder(out, null);
    encoder.writeString(new Utf8("Hello"));
    encoder.flush();

    final BinaryDecoder decoder = factory.binaryDecoder(out.toByteArray(), null);
    reader.getData().setFastReaderEnabled(false);
    final MyData read = reader.read(null, decoder);
    Assertions.assertNotNull(read, "MyReader.newInstanceFromString was not called");
    Assertions.assertEquals("Hello", read.getContent());
  }

  public static class MyData {
    private final String content;

    public MyData(String content) {
      this.content = content;
    }

    public String getContent() {
      return content;
    }
  }

  public static class MyReader extends SpecificDatumReader<MyData> {

    MyReader() {
      // Use a new data model instead of the singleton in order to avoid modifying the
      // setFastReaderEnabled state for other tests.
      super(null, null, new SpecificData());
    }

    @Override
    protected Class findStringClass(Schema schema) {
      return MyData.class;
    }

    @Override
    protected Object newInstanceFromString(Class c, String s) {
      return new MyData(s);
    }
  }
}
