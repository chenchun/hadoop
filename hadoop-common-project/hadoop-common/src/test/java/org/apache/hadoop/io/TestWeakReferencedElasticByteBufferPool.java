/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.io;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;

/**
 * Unit tests for {@code WeakReferencedElasticByteBufferPool}.
 */
@RunWith(Parameterized.class)
public class TestWeakReferencedElasticByteBufferPool {

  private final boolean isDirect;

  private final String type;

  @Parameterized.Parameters(name = "Buffer type : {0}")
  public static List<Object[]> params() {
    return Arrays.asList(
        new Object[]{"direct", true},
        new Object[]{"array", false}
    );
  }

  public TestWeakReferencedElasticByteBufferPool(String type, boolean isDirect) {
    this.type = type;
    this.isDirect = isDirect;
  }

  @Test
  public void testGetAndPutBasic() {
    WeakReferencedElasticByteBufferPool pool = WeakReferencedElasticByteBufferPool.getInstance();
    int bufferSize = 5;
    ByteBuffer buffer = pool.getBuffer(isDirect, bufferSize);
    assertEquals("Buffer returned should be of correct type " + type, isDirect,
        buffer.isDirect());
    assertEquals("Initial capacity of returned buffer from pool",
        bufferSize, buffer.capacity());
    assertEquals("Initial position of returned buffer from pool",
        0, buffer.position());

    byte[] arr = createByteArray(bufferSize);
    buffer.put(arr, 0, arr.length);
    buffer.flip();
    validateBufferContent(buffer, arr);
    assertEquals("Buffer's position after filling bytes in it",
        bufferSize, buffer.position());
    // releasing buffer to the pool.
    pool.putBuffer(buffer);
    assertEquals("Position should be reset to 0 after returning buffer to the pool",
        0, buffer.position());
  }

  @Test
  public void testPoolingWithDifferentSizes() {
    WeakReferencedElasticByteBufferPool pool = WeakReferencedElasticByteBufferPool.getInstance();
    ByteBuffer buffer = pool.getBuffer(isDirect, 5);
    ByteBuffer buffer1 = pool.getBuffer(isDirect, 10);
    ByteBuffer buffer2 = pool.getBuffer(isDirect, 15);

    assertEquals("Number of buffers in the pool",
        0, pool.getCurrentBuffersCount(isDirect));

    pool.putBuffer(buffer1);
    pool.putBuffer(buffer2);
    assertEquals("Number of buffers in the pool",
        2, pool.getCurrentBuffersCount(isDirect));
    ByteBuffer buffer3 = pool.getBuffer(isDirect, 12);
    assertEquals("Pooled buffer should have older capacity",
        15, buffer3.capacity());
    assertEquals("Number of buffers in the pool",
        1, pool.getCurrentBuffersCount(isDirect));
    pool.putBuffer(buffer);
    ByteBuffer buffer4 = pool.getBuffer(isDirect, 6);
    assertEquals("Pooled buffer should have older capacity",
        10, buffer4.capacity());
    assertEquals("Number of buffers in the pool", 1,
        pool.getCurrentBuffersCount(isDirect));

    pool.release();
    assertEquals("Number of buffers in the pool post release",
        0, pool.getCurrentBuffersCount(isDirect));
  }

  @Test
  public void testPoolingWithDifferentInsertionTime() {
    WeakReferencedElasticByteBufferPool pool = WeakReferencedElasticByteBufferPool.getInstance();
    ByteBuffer buffer = pool.getBuffer(isDirect, 10);
    ByteBuffer buffer1 = pool.getBuffer(isDirect, 10);
    ByteBuffer buffer2 = pool.getBuffer(isDirect, 10);

    assertEquals("Number of buffers in the pool",
        0, pool.getCurrentBuffersCount(isDirect));

    pool.putBuffer(buffer1);
    pool.putBuffer(buffer2);
    assertEquals("Number of buffers in the pool",
        2, pool.getCurrentBuffersCount(isDirect));
    ByteBuffer buffer3 = pool.getBuffer(isDirect, 10);
    // As buffer1 is returned to the pool before buffer2, it should
    // be returned when buffer of same size is asked again from
    // the pool. Memory references must match not just content
    // that is why {@code Assertions.isSameAs} is used here rather
    // than usual {@code Assertions.isEqualTo}.
    assertSame("Buffers should be returned in order of their insertion time",
        buffer1, buffer3);
    pool.putBuffer(buffer);
    ByteBuffer buffer4 = pool.getBuffer(isDirect, 10);
    assertSame("Buffers should be returned in order of their insertion time",
        buffer2, buffer4);
  }

  @Test
  public void testGarbageCollection() {
    WeakReferencedElasticByteBufferPool pool = WeakReferencedElasticByteBufferPool.getInstance();
    ByteBuffer buffer = pool.getBuffer(isDirect, 5);
    ByteBuffer buffer1 = pool.getBuffer(isDirect, 10);
    ByteBuffer buffer2 = pool.getBuffer(isDirect, 15);
    assertEquals("Number of buffers in the pool",
        0, pool.getCurrentBuffersCount(isDirect));
    pool.putBuffer(buffer1);
    pool.putBuffer(buffer2);
    assertEquals("Number of buffers in the pool",
        2, pool.getCurrentBuffersCount(isDirect));
    // Before GC.
    ByteBuffer buffer4 = pool.getBuffer(isDirect, 12);
    assertEquals("Pooled buffer should have older capacity",
        15, buffer4.capacity());
    pool.putBuffer(buffer4);
    // Removing the references
    buffer1 = null;
    buffer2 = null;
    buffer4 = null;
    System.gc();
    ByteBuffer buffer3 = pool.getBuffer(isDirect, 12);
    assertEquals("After garbage collection new buffer should be returned with fixed capacity",
        12, buffer3.capacity());
  }

  @Test
  public void testWeakReferencesPruning() {
    WeakReferencedElasticByteBufferPool pool = WeakReferencedElasticByteBufferPool.getInstance();
    ByteBuffer buffer1 = pool.getBuffer(isDirect, 5);
    ByteBuffer buffer2 = pool.getBuffer(isDirect, 10);
    ByteBuffer buffer3 = pool.getBuffer(isDirect, 15);

    pool.putBuffer(buffer2);
    pool.putBuffer(buffer3);
    assertEquals("Number of buffers in the pool",
        2, pool.getCurrentBuffersCount(isDirect));

    // marking only buffer2 to be garbage collected.
    buffer2 = null;
    System.gc();
    ByteBuffer buffer4 = pool.getBuffer(isDirect, 10);
    // Number of buffers in the pool is 0 as one got garbage
    // collected and other got returned in above call.
    assertEquals("Number of buffers in the pool",
        0, pool.getCurrentBuffersCount(isDirect));
    assertEquals("After gc, pool should return next greater than available buffer",
        15, buffer4.capacity());
  }

  private void validateBufferContent(ByteBuffer buffer, byte[] arr) {
    for (int i=0; i<arr.length; i++) {
      assertEquals("Content of buffer at index " + i + " should match with content of byte array",
          arr[i], buffer.get());
    }
  }

  private byte[] createByteArray(int length) {
    byte[] arr = new byte[length];
    Random r = new Random();
    r.nextBytes(arr);
    return arr;
  }
}