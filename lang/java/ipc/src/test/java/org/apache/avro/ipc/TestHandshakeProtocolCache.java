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
package org.apache.avro.ipc;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;

import org.apache.avro.AvroRemoteException;
import org.apache.avro.Protocol;
import org.apache.avro.Protocol.Message;
import org.apache.avro.io.Decoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.ipc.generic.GenericRequestor;
import org.apache.avro.ipc.generic.GenericResponder;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.util.ByteBufferInputStream;
import org.apache.avro.util.ByteBufferOutputStream;
import org.junit.jupiter.api.Test;

/**
 * A peer names a protocol in the handshake by its MD5. Neither side may take
 * that name on trust: a protocol learned under a hash the peer did not prove is
 * kept out of the caches that other connections read from.
 */
public class TestHandshakeProtocolCache {

  private static Protocol protocol(String name) {
    return Protocol.parse("{\"protocol\": \"" + name + "\", \"messages\": { \"" + name.toLowerCase()
        + "\": { \"request\": [], \"response\": \"null\"} } }");
  }

  private static MD5 hashOf(Protocol protocol) {
    MD5 hash = new MD5();
    hash.bytes(protocol.getMD5());
    return hash;
  }

  // --- server side ---------------------------------------------------------

  static class TestResponder extends GenericResponder {
    TestResponder(Protocol local) {
      super(local);
    }

    @Override
    public Object respond(Message message, Object request) throws AvroRemoteException {
      return null;
    }
  }

  /** Send a handshake-only request and return the server's response. */
  private static HandshakeResponse handshake(Responder responder, MD5 clientHash, String clientProtocol)
      throws IOException {
    HandshakeRequest request = new HandshakeRequest();
    request.setClientHash(clientHash);
    request.setClientProtocol(clientProtocol);
    request.setServerHash(clientHash);
    ByteBufferOutputStream bbo = new ByteBufferOutputStream();
    Encoder out = EncoderFactory.get().binaryEncoder(bbo, null);
    new SpecificDatumWriter<>(HandshakeRequest.class).write(request, out);
    out.writeInt(0); // empty call metadata
    out.writeString(""); // no message: handshake ping
    out.flush();
    List<ByteBuffer> response = responder.respond(bbo.getBufferList());
    Decoder in = DecoderFactory.get().binaryDecoder(new ByteBufferInputStream(response), null);
    return new SpecificDatumReader<>(HandshakeResponse.class).read(null, in);
  }

  @Test
  void unverifiedClientHashIsNotCached() throws Exception {
    Responder responder = new TestResponder(protocol("CacheServer"));
    MD5 victimHash = hashOf(protocol("CacheVictim"));
    // A peer sends another client's protocol hash with a protocol of its own.
    handshake(responder, victimHash, protocol("CacheRogue").toString());
    // A later peer presenting only that hash must not be given the rogue protocol.
    assertEquals(HandshakeMatch.NONE, handshake(responder, victimHash, null).getMatch());
  }

  @Test
  void matchingClientHashIsCached() throws Exception {
    Responder responder = new TestResponder(protocol("CacheServer2"));
    Protocol client = protocol("CacheClient2");
    handshake(responder, hashOf(client), client.toString());
    assertEquals(HandshakeMatch.CLIENT, handshake(responder, hashOf(client), null).getMatch());
  }

  // --- client side ---------------------------------------------------------

  /** A server that answers every handshake with the same canned response. */
  private static class CannedTransceiver extends Transceiver {
    private final String name;
    private final HandshakeResponse response;

    CannedTransceiver(String name, String serverProtocol, MD5 serverHash) {
      this.name = name;
      this.response = new HandshakeResponse();
      this.response.setMatch(HandshakeMatch.NONE);
      this.response.setServerProtocol(serverProtocol);
      this.response.setServerHash(serverHash);
    }

    @Override
    public String getRemoteName() {
      return name;
    }

    @Override
    public List<ByteBuffer> transceive(List<ByteBuffer> request) throws IOException {
      ByteBufferOutputStream bbo = new ByteBufferOutputStream();
      Encoder out = EncoderFactory.get().binaryEncoder(bbo, null);
      new SpecificDatumWriter<>(HandshakeResponse.class).write(response, out);
      out.flush();
      return bbo.getBufferList();
    }

    @Override
    public List<ByteBuffer> readBuffers() {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeBuffers(List<ByteBuffer> buffers) {
      throw new UnsupportedOperationException();
    }
  }

  @Test
  void unverifiedServerHashIsNotCached() throws Exception {
    Protocol local = protocol("CacheLocal");
    Protocol real = protocol("CacheReal");
    MD5 realHash = hashOf(real);

    // A rogue server answers with the real server's protocol hash, but its own
    // text.
    new GenericRequestor(local, new CannedTransceiver("rogue.cache.test", protocol("CacheRogue2").toString(), realHash))
        .getRemote();
    // The real server then names its protocol with that same hash.
    new GenericRequestor(local, new CannedTransceiver("real.cache.test", real.toString(), realHash)).getRemote();

    // A later requestor for the real server must not read back the rogue protocol.
    Transceiver t = new CannedTransceiver("real.cache.test", real.toString(), realHash);
    assertEquals("CacheReal", new GenericRequestor(local, t).getRemote().getName());
  }
}
