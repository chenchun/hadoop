package org.apache.hadoop.util;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class PropertyUtil {
  public static void setApplicationId(String applicationId){
    System.setProperty("yarn_applicationId",applicationId);
  }

  public static String getApplicationId(){
    return System.getProperty("yarn_applicationId");
  }
  public static String tranYarnContainerId2YarnAppId(String containerId){
    final String patternStr = "(\\d{13}_\\d{4,})";
    final Pattern pattern = Pattern.compile(patternStr);
    if( containerId == null ){
      return null;
    }
    String applicationId = null;
    Matcher matcher = pattern.matcher(containerId);
    if (matcher.find()) {
      String id = matcher.group(0);
      if (id != null) {
        applicationId = "application_" + id;
      }
    }
    return applicationId;
  }
}
