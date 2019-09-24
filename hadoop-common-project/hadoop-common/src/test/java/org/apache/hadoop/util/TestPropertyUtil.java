package org.apache.hadoop.util;

import org.junit.Assert;
import org.junit.Test;

public class TestPropertyUtil {
  @Test
  public void testTranYarnContainerId2YarnAppId(){
    String appId = PropertyUtil.tranYarnContainerId2YarnAppId("container_1568882197975_0004_01_000002");
    Assert.assertEquals("application_1568882197975_0004",appId);
  }
}
