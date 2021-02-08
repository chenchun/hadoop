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
package org.apache.hadoop.hdfs.server.namenode.ha;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.HAUtilClient;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A FailoverProxyProvider implementation which allows one to configure two URIs
 * to connect to during fail-over. The first configured address is tried first,
 * and on a fail-over event the other address is tried.
 */
public class ConfiguredFailoverProxyProvider<T> extends
    AbstractNNFailoverProxyProvider<T> {

  private static final Logger LOG =
      LoggerFactory.getLogger(ConfiguredFailoverProxyProvider.class);

  protected final Configuration conf;
  protected final List<AddressRpcProxyPair<T>> proxies =
      new ArrayList<AddressRpcProxyPair<T>>();
  private final UserGroupInformation ugi;
  protected final Class<T> xface;

  private int currentProxyIndex = 0;
  private boolean cacheActiveEnabled;
  private File cacheActiveFile;
  private static final Object FILE_SYNC_OBJ = new Object();

  private final HAProxyFactory<T> factory;

  public ConfiguredFailoverProxyProvider(Configuration conf, URI uri,
      Class<T> xface, HAProxyFactory<T> factory) {
    this.xface = xface;
    this.conf = new Configuration(conf);
    int maxRetries = this.conf.getInt(
        HdfsClientConfigKeys.Failover.CONNECTION_RETRIES_KEY,
        HdfsClientConfigKeys.Failover.CONNECTION_RETRIES_DEFAULT);
    this.conf.setInt(
        CommonConfigurationKeysPublic.IPC_CLIENT_CONNECT_MAX_RETRIES_KEY,
        maxRetries);

    int maxRetriesOnSocketTimeouts = this.conf.getInt(
        HdfsClientConfigKeys.Failover.CONNECTION_RETRIES_ON_SOCKET_TIMEOUTS_KEY,
        HdfsClientConfigKeys.Failover.CONNECTION_RETRIES_ON_SOCKET_TIMEOUTS_DEFAULT);
    this.conf.setInt(
            CommonConfigurationKeysPublic
                    .IPC_CLIENT_CONNECT_MAX_RETRIES_ON_SOCKET_TIMEOUTS_KEY,
            maxRetriesOnSocketTimeouts);

    try {
      ugi = UserGroupInformation.getCurrentUser(conf);

      Map<String, Map<String, InetSocketAddress>> map =
          DFSUtilClient.getHaNnRpcAddresses(conf);
      Map<String, InetSocketAddress> addressesInNN = map.get(uri.getHost());

      if (addressesInNN == null || addressesInNN.size() == 0) {
        throw new RuntimeException("Could not find any configured addresses " +
            "for URI " + uri);
      }

      Collection<InetSocketAddress> addressesOfNns = addressesInNN.values();
      for (InetSocketAddress address : addressesOfNns) {
        proxies.add(new AddressRpcProxyPair<T>(address));
      }

      // Randomize the list to prevent all clients pointing to the same one
      boolean randomized = getRandomOrder(conf, uri);
      if (randomized) {
        Collections.shuffle(proxies);
      }

      // The client may have a delegation token set for the logical
      // URI of the cluster. Clone this token to apply to each of the
      // underlying IPC addresses so that the IPC code can find it.
      HAUtilClient.cloneDelegationTokenForLogicalUri(ugi, uri, addressesOfNns);
      this.factory = factory;
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    this.cacheActiveEnabled = this.conf.getBoolean(
        HdfsClientConfigKeys.Failover.CACHE_ACTIVE_ENABLED_KEY,
        HdfsClientConfigKeys.Failover.CACHE_ACTIVE_ENABLED_DEFAULT);
    String cacheActiveDir = this.conf.get(
        HdfsClientConfigKeys.Failover.CACHE_ACTIVE_DIR_KEY,
        HdfsClientConfigKeys.Failover.CACHE_ACTIVE_DIR_DEFAULT);
    this.cacheActiveFile = new File(cacheActiveDir, uri.getHost());
    this.currentProxyIndex = getActiveIndex();
  }

  @Override
  public Class<T> getInterface() {
    return xface;
  }

  /**
   * Lazily initialize the RPC proxy object.
   */
  @Override
  public synchronized ProxyInfo<T> getProxy() {
    AddressRpcProxyPair<T> current = proxies.get(currentProxyIndex);
    if (current.namenode == null) {
      try {
        current.namenode = factory.createProxy(conf,
            current.address, xface, ugi, false, getFallbackToSimpleAuth());
      } catch (IOException e) {
        LOG.error("Failed to create RPC proxy to NameNode", e);
        throw new RuntimeException(e);
      }
    }
    return new ProxyInfo<T>(current.namenode, current.address.toString());
  }

  @Override
  public  void performFailover(T currentProxy) {
    incrementProxyIndex();
    writeActiveCache();
  }

  synchronized void incrementProxyIndex() {
    currentProxyIndex = (currentProxyIndex + 1) % proxies.size();
  }

  /**
   * A little pair object to store the address and connected RPC proxy object to
   * an NN. Note that {@link AddressRpcProxyPair#namenode} may be null.
   */
  private static class AddressRpcProxyPair<T> {
    public final InetSocketAddress address;
    public T namenode;

    public AddressRpcProxyPair(InetSocketAddress address) {
      this.address = address;
    }
  }

  /**
   * Close all the proxy objects which have been opened over the lifetime of
   * this proxy provider.
   */
  @Override
  public synchronized void close() throws IOException {
    for (AddressRpcProxyPair<T> proxy : proxies) {
      if (proxy.namenode != null) {
        if (proxy.namenode instanceof Closeable) {
          ((Closeable)proxy.namenode).close();
        } else {
          RPC.stopProxy(proxy.namenode);
        }
      }
    }
  }

  /**
   * Logical URI is required for this failover proxy provider.
   */
  @Override
  public boolean useLogicalURI() {
    return true;
  }

  /**
   * Write active NameNode to cache file.
   */
  private void writeActiveCache() {
    if (!cacheActiveEnabled) {
      return;
    }

    String currentActive =
        proxies.get(currentProxyIndex).address.getHostString();

    synchronized (FILE_SYNC_OBJ) {
      try (RandomAccessFile raf = new RandomAccessFile(cacheActiveFile, "rw");
          FileChannel fc = raf.getChannel();
          FileLock lock = fc.tryLock(0, Long.MAX_VALUE, false)) {
        if (lock != null) {
          raf.setLength(0);
          raf.writeBytes(currentActive);
          boolean ret = cacheActiveFile.setWritable(true, false)
                        && cacheActiveFile.setReadable(true, false);
          if (!ret) {
            throw new IOException("Cannot set file rw mode.");
          }
          LOG.debug("Succeed in writing current active NameNode "
              + currentActive + " to cache file " + cacheActiveFile);
        }
      } catch (Throwable e) {
        LOG.warn("Failed to write current active NameNode " + currentActive
            + " to cache file " + cacheActiveFile + ", It may be due to "
            + "permission issues, the dfs.client.failover.cache-active.dir "
            + "must be properly configured!", e);
      }
    }
  }

  /**
   * Read active NameNode from cache file.
   */
  private int getActiveIndex() {
    if (!cacheActiveEnabled) {
      return 0;
    }

    String currentActive = null;
    int activeindex = 0;

    synchronized (FILE_SYNC_OBJ) {
      if (!cacheActiveFile.exists()) {
        return 0;
      }

      try (RandomAccessFile raf = new RandomAccessFile(cacheActiveFile, "rw");
          FileChannel fc = raf.getChannel();
          FileLock lock = fc.tryLock(0, Long.MAX_VALUE, true)) {
        if (lock != null) {
          currentActive = raf.readLine();
        }
      } catch (Throwable e) {
        LOG.warn("Failed to read active NameNode from cache file "
            + cacheActiveFile + ", It may be due to permission issues, the "
            + "dfs.client.failover.cache-active.dir must be properly "
            + "configured! Now we will begin from index 0.", e);
        return 0;
      }
    }

    for (int i = 0; i < proxies.size(); i++) {
      if (proxies.get(i).address.getHostString().equals(currentActive)) {
        activeindex = i;
        break;
      }
    }
    return activeindex;
  }
}
