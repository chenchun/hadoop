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
import org.apache.commons.io.FileUtils;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.classification.InterfaceStability;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.StringUtils;
import org.apache.hadoop.yarn.api.records.ContainerId;
import org.apache.hadoop.yarn.api.records.Resource;
import org.apache.hadoop.yarn.conf.YarnConfiguration;
import org.apache.hadoop.yarn.exceptions.YarnException;
import org.apache.hadoop.yarn.server.nodemanager.Context;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.container.Container;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.privileged.PrivilegedOperation;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.resources.numa.NumaResourceAllocation;
import org.apache.hadoop.yarn.server.nodemanager.containermanager.linux.resources.numa.NumaResourceAllocator;
import org.apache.hadoop.yarn.server.nodemanager.util.NodeManagerHardwareUtils;
import org.apache.hadoop.yarn.util.ResourceCalculatorPlugin;
import org.apache.hadoop.yarn.util.LinuxResourceCalculatorPlugin;

import java.io.File;
import java.io.IOException;
import java.util.*;

/**
 * An implementation for using CGroups to restrict CPU usage on some of cores
 * on Linux. This is implemented using cpuset.cpus to restrict usage of all YARN
 * containers.
 *
 */
@InterfaceStability.Unstable
@InterfaceAudience.Private
public class CGroupsCpuSetResourceHandlerImpl implements CpuResourceHandler {

  static final Log LOG = LogFactory.getLog(CGroupsCpuSetResourceHandlerImpl.class);

  private CGroupsHandler cGroupsHandler;
  private float yarnProcessors;
  private String cpusets;
  private String cpumems;
  private String totalCpus;
  private String cpusetPath;
  private boolean cpusetNumaEnabled;
  private NumaResourceAllocator numaResourceAllocator;
  private HashMap<String, String> numacpus = new HashMap<String, String>();
  private static final CGroupsHandler.CGroupController CPUSET =
          CGroupsHandler.CGroupController.CPUSET;

  CGroupsCpuSetResourceHandlerImpl(CGroupsHandler cGroupsHandler, Context nmContext) {
    this.cGroupsHandler = cGroupsHandler;
    numaResourceAllocator = new NumaResourceAllocator(nmContext);
  }

  @Override
  public List<PrivilegedOperation> bootstrap(Configuration conf)
          throws ResourceHandlerException {
    try {
      numaResourceAllocator.init(conf);
    } catch (YarnException e) {
      throw new ResourceHandlerException(e);
    }
    return bootstrap(
            new LinuxResourceCalculatorPlugin(), conf);
  }

  @VisibleForTesting
  List<PrivilegedOperation> bootstrap(
          ResourceCalculatorPlugin plugin, Configuration conf)
          throws ResourceHandlerException {
    this.cGroupsHandler.mountCGroupController(CPUSET);

    cpusetPath = cGroupsHandler.getControllerPath(CPUSET);

    boolean cpusetEnabled = conf.getBoolean(
            YarnConfiguration.NM_RESOURCE_LIMITED_PHYSICAL_CPU_SET,
            YarnConfiguration.DEFAULT_NM_RESOURCE_LIMITED_PHYSICAL_CPU_SET);
    // cpusetNumaEnabled must be in the condition of cpusetEnabled
    this.cpusetNumaEnabled = cpusetEnabled && conf.getBoolean(
            YarnConfiguration.NM_RESOURCE_LIMITED_PHYSICAL_CPU_SET_NUMA_AWARENESS,
            YarnConfiguration.DEFAULT_NM_RESOURCE_LIMITED_PHYSICAL_CPU_SET_NUMA_AWARENESS);

    // get total cpuset.cpus value
    try {
      totalCpus = getTotalCpus();
    } catch (IOException ie) {
      throw new ResourceHandlerException(ie);
    }

    if (cpusetEnabled) {
      // get assigned cpu reserved list
      HashMap<Integer, Boolean> reservedCpuMap;
      String reservedCPUList = conf.get(
              YarnConfiguration.NM_RESOURCE_RESERVED_PHYSICAL_CPU_LIST,
              YarnConfiguration.DEFAULT_NM_RESOURCE_RESERVED_PHYSICAL_CPU_LIST);
      try {
        reservedCpuMap = parseReservedCpuList(reservedCPUList);
      } catch (IOException ie) {
        throw new ResourceHandlerException(ie);
      }

      // cap overall usage to the number of cores allocated to YARN
      LinuxResourceCalculatorPlugin lxplugin = (LinuxResourceCalculatorPlugin) plugin;
      // cap overall usage to the number of cores allocated to YARN
      yarnProcessors = (lxplugin.getNumProcessors() * NodeManagerHardwareUtils.getNodeCpuPercentage(conf)) / 100.0f;

      HashMap<Integer, ArrayList<Integer>> systemProcessors = numaResourceAllocator.getCpuSets();
      setRestrictCpus(systemProcessors, reservedCpuMap, (int) yarnProcessors);
    } else {
      cpusets = totalCpus;
    }
    LOG.info("cpuset result: total available cores: " + cpusets + ", numa cores: " + numacpus);

    // get cpuset.mems value
    try {
      cpumems = getTotalMems();
    } catch (IOException ie) {
      throw new ResourceHandlerException(ie);
    }

    if (cpusets == "" || cpumems == "")
      throw new IllegalArgumentException("Got error: restrictMems=" + cpusets + ", restrictMems=" + cpumems);
    LOG.info("Yarn containers will restricting to cpus:" + cpusets + ", mems:" + cpumems);

    // updating hadoop-yarn with total cpus, just limiting cpus in container level.
    cGroupsHandler.updateCGroupParam(CPUSET, "", CGroupsHandler.CGROUP_CPUSET_CPUS, totalCpus);
    cGroupsHandler.updateCGroupParam(CPUSET, "", cGroupsHandler.CGROUP_CPUSET_MEMS, cpumems);

    boolean exited;
    try {
      exited = totalCpuSetExisted(totalCpus);
    } catch (IOException ie) {
      throw new ResourceHandlerException(ie);
    }
    if (!exited) {
      // Check if set successfully
      throw new ResourceHandlerException("cpuset limit set failed: " + totalCpus);
    }

    return null;
  }

  @InterfaceAudience.Private
  private boolean totalCpuSetExisted(String existedCpus) throws IOException {
    String controllerPath = this.cGroupsHandler.getPathForCGroup(CPUSET, "");
    File cpusFile = new File(controllerPath, CPUSET.getName() + "." + this.cGroupsHandler.CGROUP_CPUSET_CPUS);
    if (cpusFile.exists()) {
      String contents = FileUtils.readFileToString(cpusFile, "UTF-8").trim();
      if (contents.equals(existedCpus)) {
        return true;
      }
    }
    return false;
  }

  @InterfaceAudience.Private
  private HashMap<Integer, Boolean> parseReservedCpuList(String cpuList) throws IOException {
    HashMap<Integer, Boolean> reservedCpuMap = new HashMap<Integer, Boolean>();
    reservedCpuMap.clear();
    if (cpuList.equals("NONE")) {
      LOG.info("cpu reserved list is none");
      return reservedCpuMap;
    }

    String[] reservedArrays = cpuList.trim().split(",");
    for (int i = 0; i < reservedArrays.length; i++) {
      if (reservedArrays[i].contains("-")) {
        String[] arrays = reservedArrays[i].split("-");
        if (arrays.length != 2)
          throw new IOException("invalid cpu resrved list: " + cpuList);

        int startIndex = Integer.parseInt(arrays[0]);
        int endIndex = Integer.parseInt(arrays[1]);
        for (int j = startIndex; j <= endIndex; j++)
          reservedCpuMap.put(j, true);
      } else {
        if (reservedArrays[i].length() == 0)
          continue;
        int phyid = Integer.parseInt(reservedArrays[i]);
        reservedCpuMap.put(phyid, true);
      }
    }

    return reservedCpuMap;
  }

  @InterfaceAudience.Private
  private void setRestrictCpus(HashMap<Integer, ArrayList<Integer>> systemCpuSets,
                                 HashMap<Integer, Boolean> reservedCpuSets, int processors) {
    ArrayList<Integer> cpuList = new ArrayList<Integer>();
    HashMap<Integer, ArrayList<Integer>> numaList = new HashMap<Integer, ArrayList<Integer>>();

    if (reservedCpuSets.size() == 0 && processors == 0)
      throw new IllegalArgumentException("both reserved cpu list and cpu percent num is 0!");

    if (reservedCpuSets.size() != 0 ) {
      LOG.info("assign cpu set based on reserved cpu list:" + reservedCpuSets.toString());
    } else {
      LOG.info("assign cpu set based on percent cpu number:" + processors);
    }
    for (Map.Entry<Integer, ArrayList<Integer>> entry : systemCpuSets.entrySet()) {
      // NUMA cpu list
      Integer phyid = entry.getKey();
      ArrayList<Integer> result = numaList.get(phyid);
      if (result == null) {
        result = new ArrayList<Integer>();
        numaList.put(phyid, result);
      }

      ArrayList<Integer> processorList = entry.getValue();
      int processnum = processorList.size();
      if (reservedCpuSets.size() == 0 ) {
        processnum = Math.min(processorList.size(), processors);
        if (processnum == 0)
          break;
      }

      for (int i = 0; i < processnum; i++) {
        int cpuId = processorList.get(i);
        if (reservedCpuSets.size() != 0) {
          if (!reservedCpuSets.containsKey(cpuId)) {
            cpuList.add(cpuId);
            result.add(cpuId);
          }
        } else {
          cpuList.add(cpuId);
          result.add(cpuId);
          processors--;
        }
      }
    }

    cpusets = mergeCpuList(cpuList);
    numacpus.clear();
    for (Map.Entry<Integer, ArrayList<Integer>> entry : numaList.entrySet()) {
      Integer phyid = entry.getKey();
      String cpuListStr = mergeCpuList(entry.getValue());
      numacpus.put(Integer.toString(phyid), cpuListStr);
    }
  }

  // sort the cpu id and format it, such as "0-2,5-9,10...."
  @InterfaceAudience.Private
  private String mergeCpuList(ArrayList<Integer> cpuList) {
    String cpuListStr = "";
    int cur, rbot, rtop;
    Collections.sort(cpuList);
    // we could maker sure the cpulist has at least one element
    cur = cpuList.get(0);
    rbot = cur;

    int i = 0;
    while (i < cpuList.size() + 1) {
      rtop = cur;
      if ( i < cpuList.size() )
        cur = cpuList.get(i);
      else
        cur = -1;

      if (cur == -1 || cur > rtop + 1) {
        if (cpuListStr != "")
          cpuListStr = cpuListStr + ",";
        if (rbot == rtop)
          cpuListStr = cpuListStr + String.valueOf(rbot);
        else
          cpuListStr = cpuListStr + String.valueOf(rbot) + "-" + String.valueOf(rtop);
        rbot = cur;
      }
      i++;
    }
    return cpuListStr;
  }

  // clone from parent
  @InterfaceAudience.Private
  private String getTotalMems() throws IOException {
    File memsFile = new File(this.cpusetPath, CPUSET.getName() + "." + this.cGroupsHandler.CGROUP_CPUSET_MEMS);
    if (memsFile.exists())
      return FileUtils.readFileToString(memsFile, "UTF-8").trim();
    else
      throw new IOException("cpuset.mems not existed in path:" + this.cpusetPath);
  }

  // clone from parent
  @InterfaceAudience.Private
  private String getTotalCpus() throws IOException {
    File cpusFile = new File(this.cpusetPath, CPUSET.getName() + "." + this.cGroupsHandler.CGROUP_CPUSET_CPUS);
    if (cpusFile.exists())
      return FileUtils.readFileToString(cpusFile, "UTF-8").trim();
    else
      throw new IOException("cpuset.cpus not existed in path:" + this.cpusetPath);
  }

  @Override
  public List<PrivilegedOperation> preStart(Container container)
      throws ResourceHandlerException {
    String cgroupId = container.getContainerId().toString();
    cGroupsHandler.createCGroup(CPUSET, cgroupId);
    try {
          String cpusetsStr = this.cpusets;
          String cpumemsStr = this.cpumems;
          if (cpusetNumaEnabled) {
            NumaResourceAllocation numaAllocation = numaResourceAllocator
               .allocateNumaNodes(container);
            // if allocate numa failed, just ignore
            if (null != numaAllocation) {
              Set<String> cpuNodeIds = numaAllocation.getCpuNodes();
              Set<String> cpuLists = new HashSet<>();
              for (String phyid: cpuNodeIds) {
                cpuLists.add(this.numacpus.get(phyid));
              }
              cpusetsStr = StringUtils.join(",", cpuLists);
              cpumemsStr = StringUtils.join(",", numaAllocation.getMemNodes());
            }
          }

          cGroupsHandler.updateCGroupParam(CPUSET, cgroupId,
                  CGroupsHandler.CGROUP_CPUSET_CPUS, cpusetsStr);
          cGroupsHandler.updateCGroupParam(CPUSET, cgroupId,
                  CGroupsHandler.CGROUP_CPUSET_MEMS, cpumemsStr);
    } catch (ResourceHandlerException re) {
      cGroupsHandler.deleteCGroup(CPUSET, cgroupId);
      LOG.warn("Could not update cpuset cgroup for container", re);
      throw re;
    }
    List<PrivilegedOperation> ret = new ArrayList<>();
    ret.add(new PrivilegedOperation(
            PrivilegedOperation.OperationType.ADD_PID_TO_CGROUP,
            PrivilegedOperation.CGROUP_ARG_PREFIX + cGroupsHandler
                    .getPathForCGroupTasks(CPUSET, cgroupId)));
    return ret;
  }

  @Override
  public List<PrivilegedOperation> reacquireContainer(ContainerId containerId)
      throws ResourceHandlerException {
    if (cpusetNumaEnabled) {
      try {
        numaResourceAllocator.recoverNumaResource(containerId);
      } catch (Throwable e) {
        throw new ResourceHandlerException(
                "Failed to recover numa resource for " + containerId, e);
      }
    }
    return null;
  }

  @Override
  public List<PrivilegedOperation> postComplete(ContainerId containerId)
      throws ResourceHandlerException {
    if (cpusetNumaEnabled) {
      numaResourceAllocator.releaseNumaResource(containerId);
    }
    cGroupsHandler.deleteCGroup(CPUSET, containerId.toString());
    return null;
  }

  @Override public List<PrivilegedOperation> teardown()
      throws ResourceHandlerException {
    return null;
  }
}
