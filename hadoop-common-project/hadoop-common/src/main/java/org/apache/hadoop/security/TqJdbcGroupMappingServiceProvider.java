package org.apache.hadoop.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class TqJdbcGroupMappingServiceProvider implements GroupMappingServiceProvider {
  private static final Logger LOG = LoggerFactory.getLogger(TqJdbcGroupMappingServiceProvider.class);
  private JdbcGroupProvider jdbcGroupProvider = JdbcGroupProvider.GROUP_PROVIDER;

  @Override
  public List<String> getGroups(String user) throws IOException {
    try {
      return jdbcGroupProvider.doGetGroups(user);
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
