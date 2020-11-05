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
package org.apache.hadoop.hdfs.server.namenode;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.util.Shell.ShellCommandExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.base.Charsets;

/**
 * Provide path reflection functionality.
 */
public class PathReflector {
  public static final Logger LOG =
      LoggerFactory.getLogger(PathReflector.class);
  public static final Logger VERBOSE_LOG =
      LoggerFactory.getLogger(PathReflector.class.getName() + ".Verbose");

  public static final String SCRIPT_FILE_NAME_KEY =
      "path.reflect.get-policies.script.file.name";
  private static final int INITIAL_POLICY_SIZE = 1 << 16; //64K

  private final FSNamesystem namesystem;
  private final String commandScript;
  private final boolean reflectEnabled;

  private AtomicReference<Map<Path, Path>> cache = new AtomicReference<>();

  public PathReflector(FSNamesystem namesystem, Configuration conf)
      throws IOException {
    this.namesystem = namesystem;
    this.commandScript= conf.get(SCRIPT_FILE_NAME_KEY);
    this.reflectEnabled = (this.commandScript == null ? false : true);

    if (this.reflectEnabled) {
      Map<Path, Path> policies = loadPolicies();
      cache.set(policies);
    } else {
      LOG.info("Path reflection has not been enabled.");
    }
  }

  private Map<Path, Path> loadPolicies() throws IOException {
    long startTime = System.currentTimeMillis();

    // Get all reflection policies, using shell command executor
    List<String> cmdList = new ArrayList<String>();
    cmdList.add(commandScript);

    File dir = null;
    String userDir;
    if ((userDir = System.getProperty("user.dir")) != null) {
      dir = new File(userDir);
    }
    ShellCommandExecutor s = new ShellCommandExecutor(
        cmdList.toArray(new String[cmdList.size()]), dir);

    String reflectionPolicies;
    try {
      s.execute();
      reflectionPolicies = s.getOutput();
    } catch (Exception e) {
      LOG.error("Exception running " + s, e);
      throw new IOException(e);
    }

    /*
     * Construct a temporary LinkedHashMap, path reflection policies format:
     * 1. one policy per line.
     * 2. each line should be presented as: oldPath newPath
     */
    LinkedHashMap<Path, Path> tmpCache =
        new LinkedHashMap<Path, Path>(INITIAL_POLICY_SIZE);
    BufferedReader in = new BufferedReader(new InputStreamReader(
        new ByteArrayInputStream(reflectionPolicies.getBytes())));
    for (String line = in.readLine();
        line != null && !line.trim().isEmpty(); line = in.readLine()) {
      String [] components = line.split("\\s+");
      if (components.length != 2) {
        LOG.warn("Load path reflection policy encountered exception.",
            new IOException("Illegal path reflection policy: " + line));
        continue;
      }

      Path oldPath = new Path(components[0]);
      Path newPath = new Path(components[1]);
      tmpCache.put(oldPath, newPath);
    }

    long elapsedTime = System.currentTimeMillis() - startTime;
    LOG.info("Successfully load " + tmpCache.size()
          + " path reflection policies in " + elapsedTime + " ms.");

    // Finally return an unmodifiable hashMap
    return Collections.unmodifiableMap(tmpCache);
  }

  public String reflect(String oldPath) {
    if (!reflectEnabled) {
      return oldPath;
    }

    long startTime = System.currentTimeMillis();

    // longest prefix match, find match policy, storing result in reflectedPath
    Path key = new Path(oldPath);
    Path reflectedPath = null;
    Map<Path, Path> policies = cache.get();
    while (key != null) {
      reflectedPath = policies.get(key);
      if (reflectedPath != null) {
        break;
      }
      key = key.getParent();
    }

    // cannot find any matching policy, just return old path
    if (reflectedPath == null) {
      return oldPath;
    }

    // now construct the whole new path
    Path newPath;
    if (key.toString().equals(oldPath)) {
      // fully matched
      newPath = reflectedPath;
    } else {
      // partially matched, some beginning part of the old path now
      // mapped to "reflected path"
      Path parent = reflectedPath;
      Path rest = new Path(oldPath.substring(key.toString().length()));
      newPath = Path.mergePaths(parent, rest);
    }

    long elapsedTime = System.currentTimeMillis() - startTime;
    namesystem.addPathReflectingTime((int)elapsedTime);

    VERBOSE_LOG.info("Reflect " + oldPath + " to " + newPath);
    return newPath.toString();
  }

  public void reloadPathReflectionPolicies() throws IOException {
    if (!reflectEnabled) {
      throw new IOException("Path reflection has not been enabled, please "
          + "check configuation " + SCRIPT_FILE_NAME_KEY);
    }
    Map<Path, Path> policies = loadPolicies();
    cache.set(policies);
  }

  public void dumpPathReflectionPolicies(String filename) throws IOException {
    if (!reflectEnabled) {
      throw new IOException("Path reflection has not been enabled, please "
          + "check configuation " + SCRIPT_FILE_NAME_KEY);
    }

    File file = new File(System.getProperty("hadoop.log.dir"), filename);
    PrintWriter out = new PrintWriter(new BufferedWriter(
        new OutputStreamWriter(new FileOutputStream(file), Charsets.UTF_8)));

    Map<Path, Path> policies = cache.get();
    for (Map.Entry<Path, Path> entry : policies.entrySet()) {
      out.println(entry.getKey() + "   " + entry.getValue());
    }

    out.close();
  }
}
