package org.apache.hadoop.datamap;

/**
 * send message
 */
public interface Sender {

  /**
   * init by
   * @param config
   */
  void init(String config);

  /**
   * send message to somewhere
   * @param msg
   */
  void sendMsg(String msg);

  /**
   * sender name
   * @return
   */
  String name();
}
