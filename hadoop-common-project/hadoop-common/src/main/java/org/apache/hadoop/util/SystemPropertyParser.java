package org.apache.hadoop.util;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class SystemPropertyParser {

  final String confName = "--env";
  private Map<String, String> systemProperty = new HashMap();

  public String[] parse(String args[]) {
    List<String> remainArgs = new ArrayList();
    for (int i = 0; i < args.length; i++) {
      if (confName.equals(args[i])) {
        String option = args[++i];
        if (option.indexOf("=") > -1) {
          String arr[] = option.split("=");
          if (arr.length != 2) {
            throw new RuntimeException();
          }
          systemProperty.put(arr[0], arr[1]);
          System.setProperty(arr[0], arr[1]);
        } else {
          throw new RuntimeException();
        }
      } else {
        remainArgs.add(args[i]);
      }
    }
    return remainArgs.toArray(new String[remainArgs.size()]);
  }

  public Map<String, String> getSystemProperty() {
    return systemProperty;
  }
}
