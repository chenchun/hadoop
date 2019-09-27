package org.apache.hadoop.security;

import com.tencent.tdw.security.authentication.service.SecureService;
import com.tencent.tdw.security.authentication.service.SecureServiceFactory;
import com.tencent.tdw.security.utils.PropertiesUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class TqRestGroupMappingServiceProvider implements GroupMappingServiceProvider {
  private static final Logger LOG = LoggerFactory.getLogger(TqRestGroupMappingServiceProvider.class);
  private boolean realtime = PropertiesUtils.getPropertyValueOrDefault(
      "tq.group.mapping.realtime.enable", false);
  private SecureService secureService = SecureServiceFactory.getOrCreate(SecureServiceFactory.ServiceConf.getDefault());

  @Override
  public List<String> getGroups(String user) throws IOException {

    try {
      return secureService.getGroups(user, realtime);
    } catch (Exception e) {
      LOG.warn("Failed to get group for " + user + ", by " + e.getMessage());
      return Collections.emptyList();
    }
  }

  @Override
  public void cacheGroupsRefresh() throws IOException {

  }

  @Override
  public void cacheGroupsAdd(List<String> groups) throws IOException {

  }
}
