/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.yarn.server.nodemanager.containermanager;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.annotations.VisibleForTesting;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.service.AbstractService;
import org.apache.hadoop.util.ReflectionUtils;
import org.apache.hadoop.util.Time;
import org.apache.hadoop.yarn.api.records.ContainerExitStatus;
import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.server.nodemanager.ContainerExecutor;
import org.apache.hadoop.yarn.server.nodemanager.Context;
import org.apache.hadoop.yarn.server.nodemanager.LinuxContainerExecutor;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.container.Container;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.container.ContainerKillEvent;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.container.ContainerState;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.resources.CGroupsHandler;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.resources.ResourceHandlerModule;


public class CgroupsOOMHandler extends AbstractService {

  private static final Log LOG = LogFactory.getLog(CgroupsOOMHandler.class);

  private MonitoringThread monitoringThread;
  private ContainerExecutor lce;
  private Context context;
  private CGroupsHandler cGroupsHandler;
  private CGroupsOOMKillContainerPolicy policy;

  private boolean oomHandlerEnable = false;
  // Path to the file memory.oom_control
  private String memoryCgroupPath;

  private boolean cgroup_oom = false;

  private ConcurrentHashMap<ContainerId, Container> activedContainers =
      new ConcurrentHashMap<ContainerId, Container>();

  private AtomicReference<ContainerId> containerToKill = new AtomicReference<ContainerId>();

  public CgroupsOOMHandler(Context context, ContainerExecutor lce){
    super("cgroup-OOM-handler");
    this.context = context;
    this.lce = lce;
  }

  @Override
  public void serviceInit(Configuration conf) throws Exception {

    this.oomHandlerEnable = conf.getBoolean(YarnConfiguration.NM_EMC_ENABLE,
        YarnConfiguration.DEFAULT_NM_EMC_ENABLE);
    if (!oomHandlerEnable) {
      super.serviceInit(conf);
      return;
    }

    this.cgroup_oom = conf.getBoolean(
            YarnConfiguration.NM_EMC_CGROUP_OOM_ENABLE,
            YarnConfiguration.DEFAULT_NM_EMC_CGROUP_OOM_ENABLE);
    LOG.info("emc enabled with cgroup oom config:" + this.cgroup_oom);

    if (!(lce instanceof LinuxContainerExecutor)) {
      throw new RuntimeException("enable emc, but not using linuxContainerExecutor");
    }

    libLoading();

    policy = ReflectionUtils.newInstance(
        conf.getClass(YarnConfiguration.NM_KILL_CONTAINER_POLICY,
        CGroupsOOMKillContainerDefaultPolicy.class,
        CGroupsOOMKillContainerPolicy.class),
        conf);

    cGroupsHandler = ResourceHandlerModule.getCGroupsHandler(conf);
    memoryCgroupPath = cGroupsHandler.getPathForCGroup(
        CGroupsHandler.CGroupController.MEMORY, "");
    LOG.info("memory cgroup path:" + memoryCgroupPath);

    monitoringThread = new MonitoringThread();
    this.monitoringThread.setDaemon(true);
    super.serviceInit(conf);

    LOG.info("cgroups oom handler enabled");
  }

  private boolean isEnabled() {
    // if cgroup oom is enabled, no need to start thread to listen event fd and kill job, just by cgroup oom
    return this.oomHandlerEnable && !this.cgroup_oom;
  }

  @Override
  protected void serviceStart() throws Exception {
    if (this.isEnabled()) {
      this.monitoringThread.start();
    }
    super.serviceStart();
  }

  @VisibleForTesting
  protected void libLoading() throws Exception {
    // Load the jni lib GetCgroupsEvent.so
    try {
      System.loadLibrary("GetCgroupsEvent");
    }catch(Exception e) {
      LOG.warn("Load Library [GetCgroupsEvent] failed", e);
      throw new Exception("Load Library [GetCgroupsEvent] failed");
    }
  }

  @Override
  protected void serviceStop() throws Exception {
    if (this.isEnabled()) {
      this.monitoringThread.interrupt();
      try {
        this.monitoringThread.join(500);
      } catch (InterruptedException e) { }
    }
    super.serviceStop();
  }

  private class MonitoringThread extends Thread {

    private Container containerToKill = null;
    private long lastKillTime = Time.monotonicNow();

    public MonitoringThread() throws Exception {
      super("Cgroups containers OOM Monitor");
    }

    private native int registerCgroupEvent(String path);

    private native int catchCgroupEvent();

    @Override
    public void run() {
      // if oom happens before nm restart,wait container becomes running state
      try {
        Thread.sleep(5000);
      } catch (InterruptedException e) {}

      int ret = registerCgroupEvent(memoryCgroupPath + "memory.oom_control");
      if (ret != 0) {
        LOG.warn("register event fd to cgroup failed");
        throw new RuntimeException("register event fd faild");
      }
      LOG.info("register event fd to cgroup succ");

      while (true) {
        int result = catchCgroupEvent();
        if (result == 0) {
          LOG.info("oom event happens");
          // if oom happens, we may get several notifies in short time
          if (Time.monotonicNow() - lastKillTime < 2000 &&
              containerToKill != null) {
            if (context.getContainers().containsKey(containerToKill.getContainerId())) {
              ContainerState state = containerToKill.getContainerState();
              if (state == ContainerState.RUNNING || state == ContainerState.KILLING) {
                LOG.info(containerToKill.getContainerId() +
                    " is being killed, skip oom event");
                continue;
              }
            }
          }

          containerToKill = policy.selectContainer(context.getContainers());
          if (containerToKill == null) {
            LOG.info("no container is selected, not killing any container");
            continue;
          }
          lastKillTime = Time.monotonicNow();

          containerToKill.handle(new ContainerKillEvent(containerToKill.getContainerId(),
              ContainerExitStatus.KILLED_BY_EMC,
              "container killed by cgroups oom handler"));
        } else {
          LOG.warn("catch cgroup event failed, return code:" + ret);
          break;
        }
      }
    }
  }
}
