/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */
package org.apache.avro.io;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;

class TestFastReaderBuilderConcurrency {
  @Test
  void buildsMutuallyRecursiveReadersFromOppositeRoots() throws Exception {
    Schema a = Schema.createRecord("A", null, null, false);
    Schema b = Schema.createRecord("B", null, null, false);
    a.setFields(List.of(new Schema.Field("b", Schema.createUnion(Schema.create(Schema.Type.NULL), b))));
    b.setFields(List.of(new Schema.Field("a", Schema.createUnion(Schema.create(Schema.Type.NULL), a))));

    FastReaderBuilder builder = new CoordinatedData().getFastReaderBuilder();
    ExecutorService pool = Executors.newFixedThreadPool(2, task -> {
      Thread thread = new Thread(task);
      thread.setDaemon(true);
      return thread;
    });
    try {
      Future<GenericRecord> first = pool.submit(() -> read(builder, a));
      Future<GenericRecord> second = pool.submit(() -> read(builder, b));
      checkRecord(first.get(5, TimeUnit.SECONDS), a, b);
      checkRecord(second.get(5, TimeUnit.SECONDS), b, a);
    } finally {
      pool.shutdownNow();
    }
  }

  private static GenericRecord read(FastReaderBuilder builder, Schema root) throws IOException {
    DatumReader<GenericRecord> reader = builder.createDatumReader(root);
    assertSame(reader, builder.createDatumReader(root));
    // Select the record branch of the outer union, then the null branch.
    BinaryDecoder decoder = DecoderFactory.get().binaryDecoder(new byte[] { 2, 0 }, null);
    GenericRecord record = reader.read(null, decoder);
    assertTrue(decoder.isEnd());
    return record;
  }

  private static void checkRecord(GenericRecord record, Schema root, Schema child) {
    assertSame(root, record.getSchema());
    GenericRecord nested = (GenericRecord) record.get(0);
    assertSame(child, nested.getSchema());
    assertNull(nested.get(0));
  }

  private static class CoordinatedData extends GenericData {
    private final CountDownLatch roots = new CountDownLatch(2);

    @Override
    public InstanceSupplier getNewRecordSupplier(Schema schema) {
      InstanceSupplier supplier = super.getNewRecordSupplier(schema);
      return (reuse, type) -> {
        // Let both threads acquire their root if locks are per record.
        // With a shared lock the first thread must proceed on its own.
        roots.countDown();
        try {
          roots.await(300, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new AssertionError(e);
        }
        return supplier.newInstance(reuse, type);
      };
    }
  }
}
