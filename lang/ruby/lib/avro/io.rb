# frozen_string_literal: true
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

module Avro
  module IO
    # Raised when datum is not an example of schema
    class AvroTypeError < AvroError
      def initialize(expected_schema, datum)
        super("The datum #{datum.inspect} is not an example of schema #{expected_schema}")
      end
    end

    # Raised when writer's and reader's schema do not match
    class SchemaMatchException < AvroError
      def initialize(writers_schema, readers_schema)
        super("Writer's schema #{writers_schema} and Reader's schema " +
              "#{readers_schema} do not match.")
      end
    end

    # Raised when a decoded array or map declares more elements than can be
    # backed by the input, guarding against an out-of-memory attack.
    class CollectionSizeError < AvroError; end

    # FIXME(jmhodges) move validate to this module?

    class BinaryDecoder
      # Read leaf values

      # Reads with a declared length above this many bytes are validated
      # against the number of bytes actually remaining (when the reader can
      # report its size) before allocating, to guard against an out-of-memory
      # attack from a malicious or truncated input. Smaller reads skip the
      # check to avoid per-value overhead.
      MAX_UNCHECKED_READ = 1024 * 1024

      # reader is an object on which we can call read, seek and tell.
      attr_reader :reader
      def initialize(reader)
        @reader = reader
      end

      def byte!
        @reader.readbyte
      end

      def read_null
        # null is written as zero byte's
        nil
      end

      def read_boolean
        byte! == 1
      end

      def read_int; read_long; end

      def read_long
        # int and long values are written using variable-length,
        # zig-zag coding.
        b = byte!
        n = b & 0x7F
        shift = 7
        # An Avro long is a 64-bit zig-zag varint, at most 10 bytes. Bound the
        # continuation chain so a malicious input cannot force unbounded Integer
        # growth (and heavy CPU/memory use) before any caller-side check runs.
        count = 1
        while (b & 0x80) != 0
          raise AvroError, "Varint is too long" if count >= 10
          b = byte!
          count += 1
          # The 10th byte (count == 10) contributes only bit 63; any higher
          # payload bit would push the value outside the 64-bit range.
          raise AvroError, "Varint is too long" if count == 10 && (b & 0x7E) != 0
          n |= (b & 0x7F) << shift
          shift += 7
        end
        (n >> 1) ^ -(n & 1)
      end

      def read_float
        # A float is written as 4 bytes.
        # The float is converted into a 32-bit integer using a method
        # equivalent to Java's floatToRawIntBits and then encoded in
        # little-endian format.
        read_and_unpack(4, 'e')
      end

      def read_double
        #  A double is written as 8 bytes.
        # The double is converted into a 64-bit integer using a method
        # equivalent to Java's doubleToRawLongBits and then encoded in
        # little-endian format.
        read_and_unpack(8, 'E')
      end

      def read_bytes
        # Bytes are encoded as a long followed by that many bytes of
        # data.
        read(read_long)
      end

      def read_string
        # A string is encoded as a long followed by that many bytes of
        # UTF-8 encoded character data.
        read_bytes&.force_encoding(Encoding::UTF_8)
      end

      def read(len)
        # Read n bytes. Reject a declared length that exceeds the bytes
        # actually remaining before allocating for it, to guard against an
        # out-of-memory attack from a malicious or truncated input. The check
        # is only applied to larger reads; smaller reads and stream readers that
        # cannot report their size fall back to reading directly.
        if len < 0
          # A negative length would make IO#read return the rest of the stream,
          # which bypasses the size check and can allocate without bound.
          raise AvroError, "Cannot read a negative number of bytes: #{len}"
        end
        if len > MAX_UNCHECKED_READ
          remaining = bytes_remaining
          if remaining && len > remaining
            raise AvroError, "Cannot read #{len} bytes, only #{remaining} remaining"
          end
        end
        result = @reader.read(len)
        # A truncated or partial read must not silently yield fewer bytes than
        # requested (which would surface later as confusing corruption); reject it.
        if len.positive? && (result.nil? || result.bytesize < len)
          got = result.nil? ? 0 : result.bytesize
          raise AvroError, "Truncated input: expected #{len} bytes, got #{got}"
        end
        result
      end

      # Number of bytes still available to read, or nil when the reader cannot
      # report its size. Used to reject a declared length or collection block
      # count that exceeds the data actually available before allocating for it.
      def bytes_remaining
        return nil unless @reader.respond_to?(:size) && @reader.respond_to?(:tell)
        size = @reader.size
        pos = @reader.tell
        return nil unless size.is_a?(Integer) && pos.is_a?(Integer)
        # Clamp negative (e.g. the file was truncated below the current position)
        # to 0 so callers see "no bytes available" rather than a confusing
        # negative count.
        [size - pos, 0].max
      rescue IOError, SystemCallError, NotImplementedError
        # The reader responds to #size/#tell but cannot actually report them;
        # treat the remaining size as unknown and skip the check.
        nil
      end

      def skip_null
        nil
      end

      def skip_boolean
        skip(1)
      end

      def skip_int
        skip_long
      end

      def skip_long
        b = byte!
        count = 1
        while (b & 0x80) != 0
          # A 64-bit varint is at most 10 bytes; reject an overlong continuation
          # chain so a skipped long can't force scanning unbounded input.
          raise AvroError, "Varint is too long" if count >= 10
          b = byte!
          count += 1
          # The 10th byte contributes only bit 63; reject out-of-64-bit-range
          # encodings here too so skipping is consistent with read_long.
          raise AvroError, "Varint is too long" if count == 10 && (b & 0x7E) != 0
        end
      end

      def skip_float
        skip(4)
      end

      def skip_double
        skip(8)
      end

      def skip_bytes
        skip(read_long)
      end

      def skip_string
        skip_bytes
      end

      def skip(n)
        reader.seek(reader.tell() + n)
      end

      private

      # Optimize unpacking strings when `unpack1` is available (ruby >= 2.4)
      if String.instance_methods.include?(:unpack1)

        def read_and_unpack(byte_count, format)
          @reader.read(byte_count).unpack1(format)
        end

      else

        def read_and_unpack(byte_count, format)
          @reader.read(byte_count).unpack(format)[0]
        end

      end
    end

    # Write leaf values
    class BinaryEncoder
      SINGLE_BYTES = Array.new(0x100) { |n| n.chr.b.freeze }.freeze

      attr_reader :writer

      def initialize(writer)
        @writer = writer
      end

      # null is written as zero bytes
      def write_null(_datum)
        nil
      end

      # a boolean is written as a single byte
      # whose value is either 0 (false) or 1 (true).
      def write_boolean(datum)
        writer.write(SINGLE_BYTES[datum ? 1 : 0])
      end

      # int and long values are written using variable-length,
      # zig-zag coding.
      def write_int(n)
        write_long(n)
      end

      # int and long values are written using variable-length,
      # zig-zag coding.
      def write_long(n)
        n = (n << 1) ^ (n >> 63)
        while (n & ~0x7F) != 0
          @writer.write(SINGLE_BYTES[(n & 0x7f) | 0x80])
          n >>= 7
        end
        @writer.write(SINGLE_BYTES[n])
      end

      # A float is written as 4 bytes.
      # The float is converted into a 32-bit integer using a method
      # equivalent to Java's floatToRawIntBits and then encoded in
      # little-endian format.
      def write_float(datum)
        @writer.write([datum].pack('e'))
      end

      # A double is written as 8 bytes.
      # The double is converted into a 64-bit integer using a method
      # equivalent to Java's doubleToRawLongBits and then encoded in
      # little-endian format.
      def write_double(datum)
        @writer.write([datum].pack('E'))
      end

      # Bytes are encoded as a long followed by that many bytes of data.
      def write_bytes(datum)
        write_long(datum.bytesize)
        @writer.write(datum)
      end

      # A string is encoded as a long followed by that many bytes of
      # UTF-8 encoded character data
      def write_string(datum)
        unless datum.is_a?(String) && datum.encoding == Encoding::UTF_8
          datum = datum.encode(Encoding::UTF_8) if datum.respond_to? :encode
        end
        write_bytes(datum)
      end

      # Write an arbritary datum.
      def write(datum)
        writer.write(datum)
      end
    end

    class DatumReader
      def self.match_schemas(writers_schema, readers_schema)
        Avro::SchemaCompatibility.match_schemas(writers_schema, readers_schema)
      end

      attr_accessor :writers_schema, :readers_schema

      def initialize(writers_schema=nil, readers_schema=nil)
        @writers_schema = writers_schema
        @readers_schema = readers_schema
        # Cumulative number of zero-byte-encoded collection elements (e.g. an
        # array of nulls) seen while decoding the current datum. Reset per
        # top-level #read. Such elements consume no input, so the bytes-remaining
        # check cannot bound them, and a per-collection cap is not enough either:
        # a record's schema can declare many collection fields, each block under
        # the limit but jointly unbounded. The cap is therefore applied across
        # the whole datum. See #ensure_collection_available.
        @zero_byte_items_read = 0
      end

      def read(decoder)
        self.readers_schema = writers_schema unless readers_schema
        # Start a fresh zero-byte-element budget for this datum.
        @zero_byte_items_read = 0
        read_data(writers_schema, readers_schema, decoder)
      end

      def read_data(writers_schema, readers_schema, decoder)
        # schema matching
        unless self.class.match_schemas(writers_schema, readers_schema)
          raise SchemaMatchException.new(writers_schema, readers_schema)
        end

        # schema resolution: reader's schema is a union, writer's
        # schema is not
        if readers_schema.type_sym == :union && writers_schema.type_sym != :union
          rs = readers_schema.schemas.find{|s|
            self.class.match_schemas(writers_schema, s)
          }
          return read_data(writers_schema, rs, decoder) if rs
          raise SchemaMatchException.new(writers_schema, readers_schema)
        end

        # function dispatch for reading data based on type of writer's
        # schema
        datum = case writers_schema.type_sym
        when :null;    decoder.read_null
        when :boolean; decoder.read_boolean
        when :string;  decoder.read_string
        when :int;     decoder.read_int
        when :long;    decoder.read_long
        when :float;   decoder.read_float
        when :double;  decoder.read_double
        when :bytes;   decoder.read_bytes
        when :fixed;   read_fixed(writers_schema, readers_schema, decoder)
        when :enum;    read_enum(writers_schema, readers_schema, decoder)
        when :array;   read_array(writers_schema, readers_schema, decoder)
        when :map;     read_map(writers_schema, readers_schema, decoder)
        when :union;   read_union(writers_schema, readers_schema, decoder)
        when :record, :error, :request;  read_record(writers_schema, readers_schema, decoder)
        else
          raise AvroError, "Cannot read unknown schema type: #{writers_schema.type}"
        end

        readers_schema.type_adapter.decode(datum)
      end

      def read_fixed(writers_schema, _readers_schema, decoder)
        decoder.read(writers_schema.size)
      end

      def read_enum(writers_schema, readers_schema, decoder)
        index_of_symbol = decoder.read_int
        if index_of_symbol < 0 || index_of_symbol >= writers_schema.symbols.size
          raise AvroError, "Enum symbol index #{index_of_symbol} out of range " \
                           "for #{writers_schema.symbols.size} symbols"
        end
        read_symbol = writers_schema.symbols[index_of_symbol]

        if !readers_schema.symbols.include?(read_symbol) && readers_schema.default
          read_symbol = readers_schema.default
        end

        # This implementation deviates from the spec by always returning
        # a symbol.
        read_symbol
      end

      def read_array(writers_schema, readers_schema, decoder)
        read_items = []
        min_bytes = min_bytes_per_element(writers_schema.items)
        total = 0
        block_count = decoder.read_long
        while block_count != 0
          if block_count < 0
            block_count = -block_count
            block_size = decoder.read_long
            raise AvroError, "Invalid negative block size: #{block_size}" if block_size < 0
          end
          total = ensure_collection_available(decoder, total, block_count, min_bytes)
          block_count.times do
            read_items << read_data(writers_schema.items,
                                    readers_schema.items,
                                    decoder)
          end
          block_count = decoder.read_long
        end

        read_items
      end

      def read_map(writers_schema, readers_schema, decoder)
        read_items = {}
        # Map keys are strings (>= 1 byte length prefix) plus the value.
        min_bytes = 1 + min_bytes_per_element(writers_schema.values)
        total = 0
        block_count = decoder.read_long
        while block_count != 0
          if block_count < 0
            block_count = -block_count
            block_size = decoder.read_long
            raise AvroError, "Invalid negative block size: #{block_size}" if block_size < 0
          end
          total = ensure_collection_available(decoder, total, block_count, min_bytes)
          block_count.times do
            key = decoder.read_string
            read_items[key] = read_data(writers_schema.values,
                                        readers_schema.values,
                                        decoder)
          end
          block_count = decoder.read_long
        end

        read_items
      end

      def read_union(writers_schema, readers_schema, decoder)
        index_of_schema = decoder.read_long
        if index_of_schema < 0 || index_of_schema >= writers_schema.schemas.size
          raise AvroError, "Union branch index #{index_of_schema} out of range " \
                           "for #{writers_schema.schemas.size} branches"
        end
        selected_writers_schema = writers_schema.schemas[index_of_schema]

        read_data(selected_writers_schema, readers_schema, decoder)
      end

      def read_record(writers_schema, readers_schema, decoder)
        readers_fields_hash = readers_schema.fields_hash
        read_record = {}
        writers_schema.fields.each do |field|
          readers_field = readers_fields_hash[field.name]
          if readers_field
            field_val = read_data(field.type, readers_field.type, decoder)
            read_record[field.name] = field_val
          elsif readers_schema.fields_by_alias.key?(field.name)
            readers_field = readers_schema.fields_by_alias[field.name]
            field_val = read_data(field.type, readers_field.type, decoder)
            read_record[readers_field.name] = field_val
          else
            skip_data(field.type, decoder)
          end
        end

        # fill in the default values if any fields are missing.
        # read_record keys are always reader field names, so equal size means no field is missing.
        if read_record.size < readers_fields_hash.size
          readers_fields_hash.each do |field_name, field|
            next if read_record.key?(field_name)

            if field.default?
              field_val = read_default_value(field.type, field.default)
              read_record[field.name] = field_val
            else
              raise AvroError, "Missing data for #{field.type} with no default"
            end
          end
        end

        read_record
      end

      def read_default_value(field_schema, default_value)
        # Basically a JSON Decoder?
        datum = case field_schema.type_sym
        when :null
          nil
        when :int, :long
          Integer(default_value)
        when :float, :double
          Float(default_value)
        when :boolean, :enum, :fixed, :string, :bytes
          default_value
        when :array
          read_array = []
          default_value.each do |json_val|
            item_val = read_default_value(field_schema.items, json_val)
            read_array << item_val
          end
          read_array
        when :map
          read_map = {}
          default_value.each do |key, json_val|
            map_val = read_default_value(field_schema.values, json_val)
            read_map[key] = map_val
          end
          read_map
        when :union
          read_default_value(field_schema.schemas[0], default_value)
        when :record, :error
          read_record = {}
          field_schema.fields.each do |field|
            json_val = default_value[field.name]
            json_val = field.default unless json_val
            field_val = read_default_value(field.type, json_val)
            read_record[field.name] = field_val
          end
          read_record
        else
          fail_msg = "Unknown type: #{field_schema.type}"
          raise AvroError, fail_msg
        end

        field_schema.type_adapter.decode(datum)
      end

      def skip_data(writers_schema, decoder)
        case writers_schema.type_sym
        when :null
          decoder.skip_null
        when :boolean
          decoder.skip_boolean
        when :string
          decoder.skip_string
        when :int
          decoder.skip_int
        when :long
          decoder.skip_long
        when :float
          decoder.skip_float
        when :double
          decoder.skip_double
        when :bytes
          decoder.skip_bytes
        when :fixed
          skip_fixed(writers_schema, decoder)
        when :enum
          skip_enum(writers_schema, decoder)
        when :array
          skip_array(writers_schema, decoder)
        when :map
          skip_map(writers_schema, decoder)
        when :union
          skip_union(writers_schema, decoder)
        when :record, :error, :request
          skip_record(writers_schema, decoder)
        else
          raise AvroError, "Unknown schema type: #{writers_schema.type}"
        end
      end

      def skip_fixed(writers_schema, decoder)
        decoder.skip(writers_schema.size)
      end

      def skip_enum(_writers_schema, decoder)
        decoder.skip_int
      end

      def skip_union(writers_schema, decoder)
        index = decoder.read_long
        if index < 0 || index >= writers_schema.schemas.size
          raise AvroError, "Union branch index #{index} out of range " \
                           "for #{writers_schema.schemas.size} branches"
        end
        skip_data(writers_schema.schemas[index], decoder)
      end

      def skip_array(writers_schema, decoder)
        min_bytes = min_bytes_per_element(writers_schema.items)
        skip_blocks(decoder, min_bytes) { skip_data(writers_schema.items, decoder) }
      end

      def skip_map(writers_schema, decoder)
        # Map keys are strings (>= 1 byte length prefix) plus the value.
        min_bytes = 1 + min_bytes_per_element(writers_schema.values)
        skip_blocks(decoder, min_bytes) {
          decoder.skip_string
          skip_data(writers_schema.values, decoder)
        }
      end

      def skip_record(writers_schema, decoder)
        writers_schema.fields.each{|f| skip_data(f.type, decoder) }
      end

      private
      # Minimum number of bytes a single value of the given schema can occupy on
      # the wire. Used to reject an array/map block count that could not be
      # backed by the bytes remaining. A type that can encode to zero bytes
      # (null) returns 0, which disables the check for it (so an array of nulls
      # is not falsely rejected).
      def min_bytes_per_element(schema, visited = nil)
        visited ||= {}.compare_by_identity
        case schema.type_sym
        when :null then 0
        when :float then 4
        when :double then 8
        when :fixed then schema.size
        when :record, :error, :request
          return 0 if visited[schema]
          visited[schema] = true
          total = schema.fields.sum { |field| min_bytes_per_element(field.type, visited) }
          visited.delete(schema)
          total
        else
          # boolean, int, long, bytes, string, enum, union, array, map: >= 1 byte
          # (a union encodes at least a 1-byte branch index).
          1
        end
      end

      # Reject a collection (array or map) block that could drive an unbounded
      # allocation, before iterating. A block whose declared element count could
      # not be backed by the bytes actually remaining is rejected; a block of
      # zero-byte elements (where the bytes-remaining check does not apply) is
      # bounded by a cumulative item cap; and every collection is bounded by a
      # structural cap. Returns the running total across blocks.
      #
      # Both limits default to the same values as the other Avro SDKs and can be
      # overridden (to a single value capping both) via the
      # AVRO_MAX_COLLECTION_ITEMS environment variable.
      DEFAULT_MAX_COLLECTION_ITEMS = 10_000_000       # Zero-byte element cap.
      DEFAULT_MAX_COLLECTION_STRUCTURAL = 2147483639  # Integer.MAX_VALUE - 8.

      def collection_limits
        # Memoize per reader instance: ensure_collection_available runs once per
        # block, so parsing the env var every time adds avoidable overhead for
        # collections split into many blocks. Reading it once per reader still
        # lets a new reader pick up a changed value.
        @collection_limits ||=
          begin
            env = Integer(ENV['AVRO_MAX_COLLECTION_ITEMS'], exception: false)
            if env && env >= 0
              [env, env]
            else
              [DEFAULT_MAX_COLLECTION_ITEMS, DEFAULT_MAX_COLLECTION_STRUCTURAL]
            end
          end
      end

      def ensure_collection_available(decoder, total, count, min_bytes_per_element)
        # A negative count here is corrupt/malicious data (the read/skip callers
        # already normalized a legitimate negative block count to its absolute
        # value); reject it explicitly.
        raise CollectionSizeError, "Invalid negative collection block count: #{count}" if count < 0

        total += count
        max_items, max_structural = collection_limits

        # A structural cap covers all collections, including decoders that cannot
        # report their remaining bytes.
        if total > max_structural
          raise CollectionSizeError, "Collection size #{total} exceeds the maximum allowed size of #{max_structural}"
        end

        if min_bytes_per_element <= 0
          # Zero-byte elements (e.g. null) consume no input, so the
          # bytes-remaining check cannot bound them. Cap the cumulative count
          # across the whole datum, not just this collection: a record's schema
          # can declare many zero-byte collection fields, each block under the
          # limit but jointly unbounded, so per-collection accounting would let a
          # tiny payload over-allocate in aggregate.
          @zero_byte_items_read += count
          if @zero_byte_items_read > max_items
            raise CollectionSizeError, "Collection of zero-byte elements (#{@zero_byte_items_read}) exceeds the maximum allowed size of #{max_items}"
          end
        elsif decoder.respond_to?(:bytes_remaining)
          # A decoder that implements the read protocol but not #bytes_remaining
          # (e.g. a custom decoder) cannot report the remaining size; skip the
          # byte check for it rather than raising NoMethodError.
          remaining = decoder.bytes_remaining
          # Compare via integer division rather than multiplying, so a huge count
          # does not create a large intermediate product.
          if remaining && count > remaining / min_bytes_per_element
            raise CollectionSizeError, "Collection claims #{count} elements with at least #{min_bytes_per_element} bytes each, but only #{remaining} bytes are available"
          end
        end

        total
      end

      def skip_blocks(decoder, min_bytes = 0, &blk)
        total = 0
        block_count = decoder.read_long
        while block_count != 0
          if block_count < 0
            # A negative count declares abs(count) items preceded by a block
            # byte-size. Bound the count too (so it can't bypass the caps), and
            # reject a negative byte-size (which would seek the reader backwards)
            # or one larger than the bytes remaining (a truncated input that would
            # otherwise seek past EOF) before skipping the whole block by its size.
            block_count = -block_count
            block_size = decoder.read_long
            raise AvroError, "Invalid negative block size: #{block_size}" if block_size < 0
            if decoder.respond_to?(:bytes_remaining)
              remaining = decoder.bytes_remaining
              if remaining && block_size > remaining
                raise AvroError, "Cannot skip #{block_size} bytes, only #{remaining} remaining"
              end
            end
            total = ensure_collection_available(decoder, total, block_count, min_bytes)
            decoder.skip(block_size)
          else
            total = ensure_collection_available(decoder, total, block_count, min_bytes)
            block_count.times(&blk)
          end
          block_count = decoder.read_long
        end
      end
    end # DatumReader

    # DatumWriter for generic ruby objects
    class DatumWriter
      VALIDATION_OPTIONS = { recursive: false, encoded: true }.freeze
      CONTAINER_TYPES = Set[:array, :map, :union, :record, :error, :request].freeze

      attr_accessor :writers_schema
      def initialize(writers_schema=nil)
        @writers_schema = writers_schema
      end

      def write(datum, encoder)
        write_data(writers_schema, datum, encoder)
      end

      def write_data(writers_schema, logical_datum, encoder)
        datum = writers_schema.type_adapter.encode(logical_datum)

        # Non-recursive validation always succeeds for container types
        unless CONTAINER_TYPES.include?(writers_schema.type_sym) ||
               Schema.validate(writers_schema, datum, VALIDATION_OPTIONS)
          raise AvroTypeError.new(writers_schema, datum)
        end

        # function dispatch to write datum
        case writers_schema.type_sym
        when :null;    encoder.write_null(datum)
        when :boolean; encoder.write_boolean(datum)
        when :string;  encoder.write_string(datum)
        when :int;     encoder.write_int(datum)
        when :long;    encoder.write_long(datum)
        when :float;   encoder.write_float(datum)
        when :double;  encoder.write_double(datum)
        when :bytes;   encoder.write_bytes(datum)
        when :fixed;   write_fixed(writers_schema, datum, encoder)
        when :enum;    write_enum(writers_schema, datum, encoder)
        when :array;   write_array(writers_schema, datum, encoder)
        when :map;     write_map(writers_schema, datum, encoder)
        when :union;   write_union(writers_schema, datum, encoder)
        when :record, :error, :request;  write_record(writers_schema, datum, encoder)
        else
          raise AvroError.new("Unknown type: #{writers_schema.type}")
        end
      end

      def write_fixed(_writers_schema, datum, encoder)
        encoder.write(datum)
      end

      def write_enum(writers_schema, datum, encoder)
        index_of_datum = writers_schema.symbols.index(datum)
        encoder.write_int(index_of_datum)
      end

      def write_array(writers_schema, datum, encoder)
        raise AvroTypeError.new(writers_schema, datum) unless datum.is_a?(Array)
        if datum.size > 0
          encoder.write_long(datum.size)
          datum.each do |item|
            write_data(writers_schema.items, item, encoder)
          end
        end
        encoder.write_long(0)
      end

      def write_map(writers_schema, datum, encoder)
        raise AvroTypeError.new(writers_schema, datum) unless datum.is_a?(Hash)
        if datum.size > 0
          encoder.write_long(datum.size)
          datum.each do |k,v|
            encoder.write_string(k)
            write_data(writers_schema.values, v, encoder)
          end
        end
        encoder.write_long(0)
      end

      def write_union(writers_schema, datum, encoder)
        index_of_schema = writers_schema.schemas.find_index do |schema|
          # Optimize away expensive validation calls for the common null type
          schema.type_sym == :null ? datum.nil? : Schema.validate(schema, datum)
        end

        unless index_of_schema
          raise AvroTypeError.new(writers_schema, datum)
        end

        encoder.write_long(index_of_schema)
        write_data(writers_schema.schemas[index_of_schema], datum, encoder)
      end

      def write_record(writers_schema, datum, encoder)
        raise AvroTypeError.new(writers_schema, datum) unless datum.is_a?(Hash)
        writers_schema.fields.each do |field|
          write_data(field.type, datum.key?(field.name) ? datum[field.name] : datum[field.name.to_sym], encoder)
        end
      end
    end # DatumWriter
  end
end
