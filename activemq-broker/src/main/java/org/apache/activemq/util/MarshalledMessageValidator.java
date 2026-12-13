/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.util;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.zip.InflaterInputStream;

import javax.jms.MessageFormatException;

import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQStreamMessage;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.Message;

/**
 * Validates the marshalled properties and body of a {@link Message} received by the broker
 * before anything unmarshals them.
 * <p>
 * The primitive map, list, string and byte array encodings written by {@link MarshallingSupport}
 * carry their own entry counts and byte lengths, and unmarshalling them allocates collections and
 * buffers sized from those values. A crafted message can declare counts and lengths far larger
 * than the data it actually carries, which makes whoever unmarshals it (selector evaluation,
 * protocol conversion, browsing, a consumer) allocate excessive amounts of memory, or it can nest
 * maps and lists deep enough to exhaust the stack.
 * <p>
 * This walks the encoded data without allocating anything sized from the declared values and
 * rejects the message when a declared count or length is larger than the data remaining in the
 * buffer, when maps and lists are nested more than {@link #MAX_DEPTH} levels deep, or when the
 * encoding is otherwise unreadable.
 * <p>
 * A compressed body is inflated by whoever reads it, so its declared counts and lengths are
 * checked against the inflated data. The body is inflated once to find its inflated length,
 * without keeping the inflated data, and is rejected when it inflates to more than the maximum
 * inflated body size (see {@link #MAX_INFLATED_BODY_SIZE_PROPERTY}). It is then inflated a second
 * time and validated as a stream of that exact length. The same limit applies to the declared
 * length of a compressed bytes message body, which a reader allocates up front before inflating.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-53917">CVE-2026-53917</a>
 */
public final class MarshalledMessageValidator {

    /**
     * Maximum nesting depth of maps and lists, the top level map or stream being depth 0.
     */
    public static final int MAX_DEPTH = Byte.MAX_VALUE;

    /**
     * Name of the system property that sets the maximum number of bytes a compressed message body
     * may inflate to. Defaults to {@link #DEFAULT_MAX_INFLATED_BODY_SIZE}.
     */
    public static final String MAX_INFLATED_BODY_SIZE_PROPERTY = "org.apache.activemq.MAX_INFLATED_BODY_SIZE";

    /**
     * Default maximum number of bytes a compressed message body may inflate to, 100 MB which is
     * the wireFormat.maxFrameSize the transport connectors of the default broker configuration
     * accept for a whole uncompressed frame.
     */
    public static final int DEFAULT_MAX_INFLATED_BODY_SIZE = 100 * 1024 * 1024;

    private static final int MAX_INFLATED_BODY_SIZE = maxInflatedBodySize();

    // The smallest possible encoded map entry is an empty key (unsigned short length)
    // followed by a NULL type byte and the smallest list element is a NULL type byte.
    // A declared number of entries can never be larger than the remaining bytes allow.
    private static final int MIN_MAP_ENTRY_SIZE = 3;
    private static final int MIN_LIST_ELEMENT_SIZE = 1;

    // A compressed bytes message body starts with the int length of the uncompressed bytes
    private static final int COMPRESSED_BYTES_LENGTH_SIZE = 4;

    private static final int INFLATE_BUFFER_SIZE = 8 * 1024;

    private MarshalledMessageValidator() {
    }

    /**
     * Validates the marshalled properties and, for map, text, stream and compressed bytes
     * messages, the marshalled body of the given message.
     *
     * @param message the message to validate
     * @throws MessageFormatException if the marshalled data is malformed, declares sizes
     *         larger than the data it contains or a compressed body inflates to more than
     *         the maximum inflated body size
     */
    public static void validate(Message message) throws MessageFormatException {
        validate(message, MAX_INFLATED_BODY_SIZE);
    }

    /**
     * Validates the marshalled properties and, for map, text, stream and compressed bytes
     * messages, the marshalled body of the given message.
     *
     * @param message the message to validate
     * @param maxInflatedBodySize the maximum number of bytes a compressed body may inflate to
     * @throws MessageFormatException if the marshalled data is malformed, declares sizes
     *         larger than the data it contains or a compressed body inflates to more than
     *         maxInflatedBodySize bytes
     */
    public static void validate(Message message, int maxInflatedBodySize) throws MessageFormatException {
        if (message == null) {
            return;
        }

        try {
            ByteSequence properties = message.getMarshalledProperties();
            if (!isEmpty(properties)) {
                // properties are never compressed
                validatePrimitiveMap(createInput(properties), 0);
            }

            validateBody(message, maxInflatedBodySize);
        } catch (IOException e) {
            throw JMSExceptionSupport.createMessageFormatException(e);
        }
    }

    private static void validateBody(Message message, int maxInflatedBodySize) throws IOException {
        ByteSequence content = message.getContent();
        // an empty buffer does not declare any sizes so there is nothing to validate
        if (isEmpty(content)) {
            return;
        }

        if (message instanceof ActiveMQBytesMessage) {
            // an uncompressed bytes body is read as is, a compressed one declares its inflated length
            if (message.isCompressed()) {
                validateCompressedBytes(content, maxInflatedBodySize);
            }
            return;
        }

        if (!(message instanceof ActiveMQMapMessage || message instanceof ActiveMQTextMessage
                || message instanceof ActiveMQStreamMessage)) {
            return;
        }

        DataInputStream in;
        if (message.isCompressed()) {
            int inflatedLength = inflatedLength(content, 0, maxInflatedBodySize);
            if (inflatedLength == 0) {
                // nothing inflated so it does not declare any sizes
                return;
            }
            in = new DataInputStream(new KnownLengthInputStream(inflate(content, 0), inflatedLength));
        } else {
            in = createInput(content);
        }

        try {
            if (message instanceof ActiveMQMapMessage) {
                validatePrimitiveMap(in, 0);
            } else if (message instanceof ActiveMQTextMessage) {
                validateText(in);
            } else {
                validateStream(in);
            }
        } finally {
            in.close();
        }
    }

    private static boolean isEmpty(ByteSequence sequence) {
        return sequence == null || sequence.getData() == null || sequence.getLength() <= 0;
    }

    private static DataInputStream createInput(ByteSequence sequence) {
        // available() of a ByteArrayInputStream is the exact number of remaining bytes
        return new DataInputStream(new ByteArrayInputStream(sequence.getData(), sequence.getOffset(), sequence.getLength()));
    }

    // Inflates the zlib compressed data of the sequence starting at the given offset, the
    // same format the client compresses message bodies with
    private static InputStream inflate(ByteSequence sequence, int offset) {
        return new InflaterInputStream(new ByteArrayInputStream(sequence.getData(),
                sequence.getOffset() + offset, sequence.getLength() - offset));
    }

    // Inflates the compressed data without keeping it and returns the number of inflated bytes,
    // failing as soon as more than maxInflatedBodySize bytes have been inflated
    private static int inflatedLength(ByteSequence sequence, int offset, int maxInflatedBodySize) throws IOException {
        InputStream in = inflate(sequence, offset);
        try {
            byte[] buffer = new byte[INFLATE_BUFFER_SIZE];
            long length = 0;
            int read;
            while ((read = in.read(buffer)) != -1) {
                length += read;
                if (length > maxInflatedBodySize) {
                    throw new IOException("Inflated message body is larger than the allowed size: " + maxInflatedBodySize);
                }
            }
            return (int) length;
        } finally {
            in.close();
        }
    }

    // Body of a compressed ActiveMQBytesMessage, the int length of the uncompressed bytes followed
    // by the compressed bytes. A reader allocates a buffer of the declared length to inflate into.
    private static void validateCompressedBytes(ByteSequence content, int maxInflatedBodySize) throws IOException {
        int length = createInput(content).readInt();
        if (length < 0) {
            throw new IOException("Invalid compressed bytes message length: " + length);
        }
        if (length > inflatedLength(content, COMPRESSED_BYTES_LENGTH_SIZE, maxInflatedBodySize)) {
            throw new IOException("Read is greater than remaining available data in the stream");
        }
    }

    // Body of an ActiveMQTextMessage, an int length (-1 for null) followed by the UTF-8 bytes
    private static void validateText(DataInputStream in) throws IOException {
        validateRemaining(in, in.readInt());
    }

    // Body of an ActiveMQStreamMessage, a sequence of type tagged primitives up to the end of the data
    private static void validateStream(DataInputStream in) throws IOException {
        while (in.available() > 0) {
            validatePrimitive(in, 1);
        }
    }

    private static void validatePrimitiveMap(DataInputStream in, int depth) throws IOException {
        validateDepth(depth);

        int size = in.readInt();
        if (size < 0) {
            // a negative size is a null map
            return;
        }
        validateCount(in, size, MIN_MAP_ENTRY_SIZE);

        for (int i = 0; i < size; i++) {
            skip(in, validateRemaining(in, in.readUnsignedShort()));
            validatePrimitive(in, depth + 1);
        }
    }

    private static void validatePrimitiveList(DataInputStream in, int depth) throws IOException {
        validateDepth(depth);

        int size = in.readInt();
        validateCount(in, size, MIN_LIST_ELEMENT_SIZE);

        for (int i = 0; i < size; i++) {
            validatePrimitive(in, depth + 1);
        }
    }

    private static void validatePrimitive(DataInputStream in, int depth) throws IOException {
        byte type = in.readByte();
        switch (type) {
        case MarshallingSupport.NULL:
            break;
        case MarshallingSupport.BOOLEAN_TYPE:
        case MarshallingSupport.BYTE_TYPE:
            skip(in, 1);
            break;
        case MarshallingSupport.CHAR_TYPE:
        case MarshallingSupport.SHORT_TYPE:
            skip(in, 2);
            break;
        case MarshallingSupport.INTEGER_TYPE:
        case MarshallingSupport.FLOAT_TYPE:
            skip(in, 4);
            break;
        case MarshallingSupport.LONG_TYPE:
        case MarshallingSupport.DOUBLE_TYPE:
            skip(in, 8);
            break;
        case MarshallingSupport.STRING_TYPE:
            skip(in, validateRemaining(in, in.readUnsignedShort()));
            break;
        case MarshallingSupport.BYTE_ARRAY_TYPE:
        case MarshallingSupport.BIG_STRING_TYPE:
            skip(in, validateRemaining(in, in.readInt()));
            break;
        case MarshallingSupport.MAP_TYPE:
            validatePrimitiveMap(in, depth);
            break;
        case MarshallingSupport.LIST_TYPE:
            validatePrimitiveList(in, depth);
            break;
        default:
            throw new IOException("Unknown primitive type: " + type);
        }
    }

    private static void validateCount(DataInputStream in, int count, int minElementSize) throws IOException {
        if ((long) count * minElementSize > in.available()) {
            throw new IOException("Read is greater than remaining available data in the stream");
        }
    }

    private static int validateRemaining(DataInputStream in, int size) throws IOException {
        // The size should never be more than what is remaining to read
        if (size > in.available()) {
            throw new IOException("Read is greater than remaining available data in the stream");
        }
        return size;
    }

    private static void validateDepth(int depth) throws IOException {
        if (depth > MAX_DEPTH) {
            throw new IOException("Max unmarshaling depth: " + MAX_DEPTH + " exceeded, depth: " + depth);
        }
    }

    private static void skip(DataInputStream in, int length) throws IOException {
        if (length > 0 && in.skipBytes(length) != length) {
            throw new EOFException("Unexpected end of marshalled data");
        }
    }

    private static int maxInflatedBodySize() {
        int size = Integer.getInteger(MAX_INFLATED_BODY_SIZE_PROPERTY, DEFAULT_MAX_INFLATED_BODY_SIZE);
        return size > 0 ? size : DEFAULT_MAX_INFLATED_BODY_SIZE;
    }

    /**
     * Reads a stream whose exact length is known up front and reports the number of bytes
     * remaining of it from {@link #available()}, so the declared sizes of an inflated body
     * can be checked against the inflated data left to read.
     */
    private static final class KnownLengthInputStream extends FilterInputStream {

        private int remaining;

        KnownLengthInputStream(InputStream in, int length) {
            super(in);
            this.remaining = length;
        }

        @Override
        public int read() throws IOException {
            if (remaining <= 0) {
                return -1;
            }
            int read = super.read();
            if (read >= 0) {
                remaining--;
            }
            return read;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            if (remaining <= 0) {
                return -1;
            }
            int read = super.read(b, off, Math.min(len, remaining));
            if (read > 0) {
                remaining -= read;
            }
            return read;
        }

        @Override
        public long skip(long n) throws IOException {
            if (n <= 0 || remaining <= 0) {
                return 0;
            }
            long skipped = super.skip(Math.min(n, remaining));
            if (skipped > 0) {
                remaining -= (int) skipped;
            }
            return skipped;
        }

        @Override
        public int available() {
            return remaining;
        }

        @Override
        public boolean markSupported() {
            return false;
        }

        @Override
        public synchronized void mark(int readlimit) {
        }

        @Override
        public synchronized void reset() throws IOException {
            throw new IOException("mark/reset not supported");
        }
    }
}
