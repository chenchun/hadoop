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

import static org.junit.Assert.assertEquals;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;

import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.junit.After;
import org.junit.Test;

import com.google.common.base.Charsets;

/**
 * This class tests ProtectionManager.
 */
public class TestPathReflector {
  private PathReflector pathReflector;
  private MiniDFSCluster cluster;

  private static final File SCRIPT = new File(
      FileUtils.getTempDirectoryPath(), "getPolicies.sh");

  private void setupCluster() throws IOException{
    Configuration conf = new HdfsConfiguration();
    conf.set(PathReflector.SCRIPT_FILE_NAME_KEY, SCRIPT.toString());
    cluster = new MiniDFSCluster.Builder(conf).build();
    cluster.waitActive();
    pathReflector = ((NameNodeRpcServer)cluster.getNameNodeRpc())
        .getPathReflector();
  }

  @After
  public void tearDown() throws IOException{
    if (cluster != null) {
      cluster.close();
    }
  }

  @Test
  public void TestPathReflectDirectories1() throws IOException {
    PrintWriter out = new PrintWriter(new BufferedWriter(
        new OutputStreamWriter(new FileOutputStream(SCRIPT), Charsets.UTF_8)));
    out.println("echo /a         /user/1");
    out.println("echo /a/b       /user/2");
    out.println("echo /a/b/c     /user/3");
    out.println("echo /a/b/c/d   /user/4");
    out.println("echo /a/b/c/dd  /user/5");
    out.close();
    FileUtil.setExecutable(SCRIPT, true);

    setupCluster();

    String oldPath = "/a";
    String newPath = "/user/1";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b";
    newPath = "/user/2";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c";
    newPath = "/user/3";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/d";
    newPath = "/user/4";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/dd";
    newPath = "/user/5";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/d/e/f/g";
    newPath = "/user/4/e/f/g";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/dd/e/f/g";
    newPath = "/user/5/e/f/g";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/bb/c/d";
    newPath = "/user/1/bb/c/d";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/aa/b/c/d";
    newPath = "/aa/b/c/d";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/aa/bb/c/d";
    newPath = "/aa/bb/c/d";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/dir1/dir2/dir3/dir4/dir5";
    newPath = "/dir1/dir2/dir3/dir4/dir5";
    assertEquals(newPath, pathReflector.reflect(oldPath));
  }

  @Test
  public void TestPathReflectDirectories2() throws IOException {
    PrintWriter out = new PrintWriter(new BufferedWriter(
        new OutputStreamWriter(new FileOutputStream(SCRIPT), Charsets.UTF_8)));
    out.println("echo /a/b/c/d/dir1  /user/1");
    out.println("echo /a/b/c/d/dir2  /user/2");
    out.println("echo /dir3          /user/3");
    out.println("echo /dir4          /user/4");
    out.close();
    FileUtil.setExecutable(SCRIPT, true);

    setupCluster();

    String oldPath = "/a";
    String newPath = "/a";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b";
    newPath = "/a/b";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c";
    newPath = "/a/b/c";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/d";
    newPath = "/a/b/c/d";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/d/dir10";
    newPath = "/a/b/c/d/dir10";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/dir100";
    newPath = "/dir100";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/dir200";
    newPath = "/dir200";
    assertEquals(newPath, pathReflector.reflect(oldPath));
  }

  @Test
  public void TestPathReflectFiles1() throws IOException {
    PrintWriter out = new PrintWriter(new BufferedWriter(
        new OutputStreamWriter(new FileOutputStream(SCRIPT), Charsets.UTF_8)));
    out.println("echo /a           /user/1");
    out.println("echo /a/b         /user/2");
    out.println("echo /a/b/c       /user/3");
    out.println("echo /a/b/c/d     /user/4");
    out.println("echo /a/b/c/dd    /user/5");
    out.println("echo /a/file.txt  /tmp/file.txt");
    out.close();
    FileUtil.setExecutable(SCRIPT, true);

    setupCluster();

    String oldPath = "/a/file.txt";
    String newPath = "/tmp/file.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/test.txt";
    newPath = "/user/1/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/test.txt";
    newPath = "/user/2/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/test.txt";
    newPath = "/user/3/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/d/test.txt";
    newPath = "/user/4/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/dd/test.txt";
    newPath = "/user/5/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/d/e/f/g/test.txt";
    newPath = "/user/4/e/f/g/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/aa/b/c/d/test.txt";
    newPath = "/aa/b/c/d/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/bb/c/d/test.txt";
    newPath = "/user/1/bb/c/d/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/dir1/dir2/dir3/dir4/dir5/test.txt";
    newPath = "/dir1/dir2/dir3/dir4/dir5/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));
  }

  @Test
  public void TestPathReflectFiles2() throws IOException {
    PrintWriter out = new PrintWriter(new BufferedWriter(
        new OutputStreamWriter(new FileOutputStream(SCRIPT), Charsets.UTF_8)));
    out.println("echo /a/b/c/dir1   /user/1");
    out.println("echo /a/b/c/dir2   /user/2");
    out.println("echo /dir3         /user/3");
    out.println("echo /dir4         /user/4");
    out.close();
    FileUtil.setExecutable(SCRIPT, true);

    setupCluster();

    String oldPath = "/a/b/c/dir1/e/f/g/test.txt";
    String newPath = "/user/1/e/f/g/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/dir2/e/f/g/test.txt";
    newPath = "/user/2/e/f/g/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/dir3/e/f/g/test.txt";
    newPath = "/user/3/e/f/g/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/dir4/e/f/g/test.txt";
    newPath = "/user/4/e/f/g/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));
  }

  @Test
  public void TestPathReflectFiles3() throws IOException {
    PrintWriter out = new PrintWriter(new BufferedWriter(
        new OutputStreamWriter(new FileOutputStream(SCRIPT), Charsets.UTF_8)));
    out.println("echo /a/b/c/dir1  /user/1");
    out.println("echo /a/b/c/dir2  /user/2");
    out.println("echo /dir3  /user/3");
    out.println("echo /dir4  /user/4");
    out.close();
    FileUtil.setExecutable(SCRIPT, true);

    setupCluster();

    String oldPath = "/a/test.txt";
    String newPath = "/a/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/a/b/c/test.txt";
    newPath = "/a/b/c/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));

    oldPath = "/dir2/test.txt";
    newPath = "/dir2/test.txt";
    assertEquals(newPath, pathReflector.reflect(oldPath));
  }
}