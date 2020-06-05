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
package org.apache.hadoop.hdfs;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.io.IOException;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class TestReInitialize {
  private static final Log LOG = LogFactory
      .getLog(TestReInitialize.class);

  private static final int BLOCKSIZE = 1024;
  private static MiniDFSCluster cluster;
  private static DistributedFileSystem dfs;
  private static final int numDataNodes = 3;
  private static final Configuration conf = new HdfsConfiguration();

  @Before
  public void startUpCluster() throws IOException {
    conf.setLong(DFSConfigKeys.DFS_NAMENODE_MIN_BLOCK_SIZE_KEY, BLOCKSIZE);
    cluster = new MiniDFSCluster.Builder(conf).numDataNodes(numDataNodes)
        .build();
    cluster.waitActive();
    dfs = cluster.getFileSystem();
  }

  @After
  public void shutDownCluster() throws IOException {
    dfs.close();
    cluster.shutdown();
  }

  @Test
  public void testReInitializeDuringWrite() throws IOException {
    Path path = new Path("/test");
    byte[] outBuffer = new byte[BLOCKSIZE/2];

    FSDataOutputStream out = dfs.create(path, true, 4096, (short)3, BLOCKSIZE);
    out.write(outBuffer);
    out.hflush();

    int timeout = 5000;
    Configuration newConf = new Configuration(conf);
    newConf.setInt(
        HdfsClientConfigKeys.DFS_CLIENT_SOCKET_CONNECTION_TIMEOUT_KEY,
        timeout);
    dfs.getClient().refreshClientSocketConnectionTimeout(newConf);
    assertEquals(timeout, dfs.getClient().getConf()
        .getClientSocketConnectionTimeout());

    Throwable ex = null;
    try {
      out.write(outBuffer);
      out.write(outBuffer);
      out.write(outBuffer);
      out.close();
    } catch (Throwable e) {
      LOG.error("TestReInitialize Failed.", e);
      ex = e;
    }
    assertNull(ex);
  }

  @Test
  public void testReInitializeDuringRead() throws IOException {
    // generate an original file.
    Path path = new Path("/test");
    byte[] outBuffer = new byte[BLOCKSIZE];
    FSDataOutputStream out = dfs.create(path, true, 4096, (short)3, BLOCKSIZE);
    out.write(outBuffer);
    out.write(outBuffer);
    out.close();

    // test reInitialize during read.
    byte[] inBuffer = new byte[BLOCKSIZE/2];
    FSDataInputStream in = dfs.open(path);
    in.readFully(inBuffer);

    int timeout = 5000;
    Configuration newConf = new Configuration(conf);
    newConf.setInt(
        HdfsClientConfigKeys.DFS_CLIENT_SOCKET_CONNECTION_TIMEOUT_KEY,
        timeout);
    dfs.getClient().refreshClientSocketConnectionTimeout(newConf);
    assertEquals(timeout, dfs.getClient().getConf()
        .getClientSocketConnectionTimeout());

    Throwable ex = null;
    try {
      while (in.read(inBuffer) != -1);
      in.close();
    } catch (Throwable e) {
      LOG.error("TestReInitialize Failed.", e);
      ex = e;
    }
    assertNull(ex);
  }

  @Test
  public void testReInitializeThenWrite() throws IOException {
    int timeout = 5000;
    Configuration newConf = new Configuration(conf);
    newConf.setInt(
        HdfsClientConfigKeys.DFS_CLIENT_SOCKET_CONNECTION_TIMEOUT_KEY,
        timeout);
    dfs.getClient().refreshClientSocketConnectionTimeout(newConf);
    assertEquals(timeout, dfs.getClient().getConf()
        .getClientSocketConnectionTimeout());

    Path path = new Path("/test");
    byte data[] = "foo".getBytes();
    Throwable ex = null;
    try {
      FSDataOutputStream out = dfs.create(path);
      out.write(data);
      out.close();
    } catch (Throwable e) {
      LOG.error("TestReInitialize Failed.", e);
      ex = e;
    }
    assertNull(ex);
  }

  public void testReInitializeThenRead() throws IOException {
    // generate an original file.
    Path path = new Path("/test");
    byte[] data = "foo".getBytes();
    FSDataOutputStream out = dfs.create(path);
    out.write(data);
    out.close();

    // reInitialize and then read.
    int timeout = 5000;
    Configuration newConf = new Configuration(conf);
    newConf.setInt(
        HdfsClientConfigKeys.DFS_CLIENT_SOCKET_CONNECTION_TIMEOUT_KEY,
        timeout);
    dfs.getClient().refreshClientSocketConnectionTimeout(newConf);
    assertEquals(timeout, dfs.getClient().getConf()
        .getClientSocketConnectionTimeout());

    Throwable ex = null;
    try {
      FSDataInputStream in = dfs.open(path);
      in.readFully(data);
      in.close();
    } catch (Throwable e) {
      LOG.error("TestReInitialize Failed.", e);
      ex = e;
    }
    assertNull(ex);
  }
}