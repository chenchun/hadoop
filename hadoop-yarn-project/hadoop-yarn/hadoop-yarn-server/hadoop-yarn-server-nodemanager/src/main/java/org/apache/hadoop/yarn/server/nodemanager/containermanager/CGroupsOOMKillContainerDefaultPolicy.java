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
package org.apache.hadoop.yarn.server.nodemanager.containermanager;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.container.Container;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.container.ContainerState;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.resources.CGroupsHandler;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.resources.ResourceHandlerException;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.resources.ResourceHandlerModule;

import java.util.Map;

public class CGroupsOOMKillContainerDefaultPolicy implements CGroupsOOMKillContainerPolicy {
  private Configuration conf;
  private CGroupsHandler cGroupsHandler;
  private final Log LOG = LogFactory.getLog(CGroupsOOMKillContainerDefaultPolicy.class);

  public CGroupsOOMKillContainerDefaultPolicy() { }

  @Override
  public void setConf(Configuration conf) {
    this.conf = conf;
    try {
      cGroupsHandler = ResourceHandlerModule.getCGroupsHandler(conf);
    } catch (ResourceHandlerException e) {
      throw new RuntimeException("get cgroups resource handler failed", e);
    }
  }

  @Override
  public Configuration getConf() {
    return conf;
  }

  @Override
  public Container selectContainer(Map<ContainerId, Container> containers) {
    long maxUsed = 0;
    long exceedMax = 0;
    Container selectedContainer = null;
    for (Map.Entry<ContainerId, Container> entry: containers.entrySet()) {

      ContainerId containerId = entry.getKey();
      Container container = entry.getValue();
      if (container.getContainerState() != ContainerState.RUNNING) {
        continue;
      }

      try {
        String usedString = cGroupsHandler.getCGroupParam(
            CGroupsHandler.CGroupController.MEMORY, containerId.toString(),
            cGroupsHandler.CGROUP_PARAM_MEMORY_USAGE_BYTES);
        long used = Long.valueOf(usedString)/(1024*1024);
        long limit = container.getResource().getMemory();
        if (used - limit > exceedMax) {
          exceedMax = used - limit;
          maxUsed = used;
          selectedContainer = container;
        }
      } catch (ResourceHandlerException e) {
        LOG.info(containerId.toString() + " could not get resource info from cgroup");
      } catch (NumberFormatException e) {
        LOG.warn(containerId.toString() + " get a wrong value from cgroup",e);
      }
    }

    if (selectedContainer != null) {
      LOG.info("select container " + selectedContainer.getContainerId() +
          " to kill, memory limit:" + selectedContainer.getResource().getMemory() +
          "M, memory usage:" + maxUsed + "M");
    }
    return selectedContainer;
  }
}
