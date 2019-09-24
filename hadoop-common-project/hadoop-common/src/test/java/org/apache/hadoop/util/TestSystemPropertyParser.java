package org.apache.hadoop.util;

import org.junit.Assert;
import org.junit.Test;

public class TestSystemPropertyParser {

  @Test
  public void testParseEnv(){
    String args[] = new String[]{
        "/data/home/hadoop-2.8.5/share/hadoop/mapreduce/hadoop-mapreduce-examples-2.8.5.jar","wordcount","/test.log","/thrteen/test/out52","--env"
        ,"datamap_jobid=123","--env","datamap_jobname=abc"
    };
    SystemPropertyParser parser = new SystemPropertyParser();
    String remainArg[] = parser.parse(args);
    Assert.assertEquals(2,parser.getSystemProperty().size());
    Assert.assertEquals("123",parser.getSystemProperty().get("datamap_jobid"));
    Assert.assertEquals("abc",parser.getSystemProperty().get("datamap_jobname"));

    Assert.assertEquals(4,remainArg.length);
    Assert.assertEquals("/data/home/hadoop-2.8.5/share/hadoop/mapreduce/hadoop-mapreduce-examples-2.8.5.jar",remainArg[0]);
    Assert.assertEquals("wordcount",remainArg[1]);
    Assert.assertEquals("/test.log",remainArg[2]);
    Assert.assertEquals("/thrteen/test/out52",remainArg[3]);
  }
}
