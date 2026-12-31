/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.shuffle.api.metadata;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.spark.annotation.Private;

/** Immutable, opaque bytes associated with one committed shuffle map attempt. */
@Private
public final class BinaryMapOutputMetadata implements MapOutputMetadata {
  private static final int MAX_BYTES = 1 << 20;

  private final byte[] data;

  public BinaryMapOutputMetadata(byte[] data) {
    if (data.length > MAX_BYTES) {
      throw new IllegalArgumentException("Map output metadata exceeds " + MAX_BYTES + " bytes");
    }
    this.data = data.clone();
  }

  public ByteBuffer asReadOnlyBuffer() {
    return ByteBuffer.wrap(data).asReadOnlyBuffer();
  }

  public void writeTo(DataOutput out) throws IOException {
    out.writeInt(data.length);
    out.write(data);
  }

  private BinaryMapOutputMetadata(DataInput in) throws IOException {
    int length = in.readInt();
    if (length < 0 || length > MAX_BYTES) {
      throw new IOException("Invalid map output metadata length: " + length);
    }
    data = new byte[length];
    in.readFully(data);
  }

  public static BinaryMapOutputMetadata readFrom(DataInput in) throws IOException {
    return new BinaryMapOutputMetadata(in);
  }
}
