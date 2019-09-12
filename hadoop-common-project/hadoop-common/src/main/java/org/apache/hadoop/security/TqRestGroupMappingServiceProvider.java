package org.apache.hadoop.security;

import com.tencent.tdw.security.authentication.service.SecureService;
import com.tencent.tdw.security.authentication.service.SecureServiceFactory;
import com.tencent.tdw.security.utils.PropertiesUtils;

import java.io.IOException;
import java.util.List;

public class TqRestGroupMappingServiceProvider implements GroupMappingServiceProvider {
  private boolean realtime = PropertiesUtils.getPropertyValueOrDefault(
    "tq.group.mapping.realtime.enable",false);
  private SecureService secureService = SecureServiceFactory.getOrCreate(SecureServiceFactory.ServiceConf.getDefault());

  @Override
  public List<String> getGroups(String user) throws IOException {
    return secureService.getGroups(user, realtime);
  }

  @Override
  public void cacheGroupsRefresh() throws IOException {

}

  @Override
  public void cacheGroupsAdd(List<String> groups) throws IOException {

  }
}
