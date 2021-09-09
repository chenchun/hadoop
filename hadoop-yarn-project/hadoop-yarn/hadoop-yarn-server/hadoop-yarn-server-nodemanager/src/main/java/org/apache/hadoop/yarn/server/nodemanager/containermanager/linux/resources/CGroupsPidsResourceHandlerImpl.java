/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 * <p/>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p/>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.resources;

import com.google.common.annotations.VisibleForTesting;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.container.Container;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.privileged.PrivilegedOperation;
import org.apache.hadoop.yarn.util.ResourceCalculatorPlugin;

import java.util.ArrayList;
import java.util.List;

/**
 * An implementation for using CGroups to restrict threads usage.
 */
@InterfaceStability.Unstable
@InterfaceAudience.Private
public class CGroupsPidsResourceHandlerImpl implements PidsResourceHandler {

  static final Log LOG = LogFactory.getLog(CGroupsPidsResourceHandlerImpl.class);

  private CGroupsHandler cGroupsHandler;
  private static final CGroupsHandler.CGroupController PIDS =
      CGroupsHandler.CGroupController.PIDS;
  private boolean threadCountLimitEnabled;
  private int threadCountMax;

  CGroupsPidsResourceHandlerImpl(CGroupsHandler cGroupsHandler) {
    this.cGroupsHandler = cGroupsHandler;
  }

  @Override
  public List<PrivilegedOperation> bootstrap(Configuration conf)
      throws ResourceHandlerException {
    return bootstrap(
        ResourceCalculatorPlugin.getResourceCalculatorPlugin(null, conf), conf);
  }

  @VisibleForTesting
  List<PrivilegedOperation> bootstrap(
      ResourceCalculatorPlugin plugin, Configuration conf)
      throws ResourceHandlerException {

    threadCountLimitEnabled =
        conf.getBoolean(YarnConfiguration.NM_LINUX_CONTAINER_THREAD_LIMIT_ENABLED,
            YarnConfiguration.DEFAULT_NM_LINUX_CONTAINER_THREAD_LIMIT_ENABLED);
    LOG.info("Container's thread count limit Enabled is "
        + threadCountLimitEnabled);
    threadCountMax =
        conf.getInt(YarnConfiguration.NM_LINUX_CONTAINER_MAX_THREAD_LIMIT,
            YarnConfiguration.DEFAULT_NM_LINUX_CONTAINER_MAX_THREAD_LIMIT);
    if (threadCountLimitEnabled){
      if(threadCountMax < 0){
        LOG.warn("thread limit is negative or little, values is " + threadCountMax+
            " ,please check the value of" +
            YarnConfiguration.NM_LINUX_CONTAINER_MAX_THREAD_LIMIT);
        threadCountMax = YarnConfiguration.DEFAULT_NM_LINUX_CONTAINER_MAX_THREAD_LIMIT;
      }
    }
    LOG.info("Container's  max  thread count  is " + threadCountMax);

    this.cGroupsHandler.mountCGroupController(PIDS);

    return null;
  }

  @Override
  public List<PrivilegedOperation> preStart(Container container)
      throws ResourceHandlerException {

    String cgroupId = container.getContainerId().toString();
    cGroupsHandler.createCGroup(PIDS, cgroupId);
    try {
      cGroupsHandler
          .updateCGroupParam(PIDS, cgroupId, CGroupsHandler.CGROUP_PIDS_MAX,
              String.valueOf(threadCountMax));
    } catch (ResourceHandlerException re) {
      cGroupsHandler.deleteCGroup(PIDS, cgroupId);
      LOG.warn("Could not update cgroup for container", re);
      throw re;
    }
    List<PrivilegedOperation> ret = new ArrayList<>();
    ret.add(new PrivilegedOperation(
        PrivilegedOperation.OperationType.ADD_PID_TO_CGROUP,
        PrivilegedOperation.CGROUP_ARG_PREFIX + cGroupsHandler
            .getPathForCGroupTasks(PIDS, cgroupId)));
    return ret;
  }

  @Override
  public List<PrivilegedOperation> reacquireContainer(ContainerId containerId)
      throws ResourceHandlerException {
    return null;
  }

  @Override
  public List<PrivilegedOperation> postComplete(ContainerId containerId)
      throws ResourceHandlerException {
    cGroupsHandler.deleteCGroup(PIDS, containerId.toString());
    return null;
  }

  @Override public List<PrivilegedOperation> teardown()
      throws ResourceHandlerException {
    return null;
  }
}
