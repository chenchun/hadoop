package org.apache.hadoop.security;

import java.io.IOException;
import java.util.List;

public class TqJdbcGroupMappingServiceProvider implements GroupMappingServiceProvider {
  private JdbcGroupProvider jdbcGroupProvider = JdbcGroupProvider.GROUP_PROVIDER;

  @Override
  public List<String> getGroups(String user) throws IOException {
    return jdbcGroupProvider.doGetGroups(user);
  }

  @Override
  public void cacheGroupsRefresh() throws IOException {

  }

  @Override
  public void cacheGroupsAdd(List<String> groups) throws IOException {

  }


}
