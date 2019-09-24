package org.apache.hadoop.hdfs;

import static org.apache.hadoop.hdfs.DFSConfigKeys.HADOOP_DATAMAP_RM_SENDER_CONFIG;
import static org.apache.hadoop.hdfs.DFSConfigKeys.HADOOP_DATAMAP_RM_SENDER_CONFIG_DEDAULT;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.datamap.MsgSender;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.spi.LoggingEvent;

public class FsAuditLogAppend extends AppenderSkeleton {

  Configuration configuration = null;

  @Override
  protected void append(LoggingEvent loggingEvent) {
    MsgSender.init(getConfig()
        .get(HADOOP_DATAMAP_RM_SENDER_CONFIG, HADOOP_DATAMAP_RM_SENDER_CONFIG_DEDAULT));
    MsgSender.sendMsg(loggingEvent.getMessage().toString());
  }

  private Configuration getConfig() {
    if(configuration==null){
      return new HdfsConfiguration();
    }
    return configuration;
  }

  @Override
  public void close() {

  }

  @Override
  public boolean requiresLayout() {
    return false;
  }
}
