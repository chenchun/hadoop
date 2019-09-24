package org.apache.hadoop.datamap;

import static org.apache.hadoop.fs.CommonConfigurationKeys.HADOOP_DATAMAP_SENDER;

import org.apache.hadoop.conf.Configuration;

public class MsgSender {

  private static Sender sender;

  private static boolean inited = false;

  public static void init(String config) {
    if (inited) {
      return;
    }
    synchronized (MsgSender.class) {
      if (inited) {
        return;
      }
      Class clazz = new Configuration().getClass(HADOOP_DATAMAP_SENDER, KafkaSender.class);
      try {
        sender = (Sender) clazz.newInstance();
        sender.init(config);
      } catch (Exception e) {
        throw new RuntimeException("MsgSender init failed.", e);
      }
      inited = true;
    }
  }

  public static void sendMsg(String msg) {
    if (!inited) {
      throw new RuntimeException("sender has not been inited.");
    }
    sender.sendMsg(msg);
  }
}
