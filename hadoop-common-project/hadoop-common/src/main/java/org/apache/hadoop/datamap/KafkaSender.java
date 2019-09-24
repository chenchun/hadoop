package org.apache.hadoop.datamap;

import java.io.IOException;
import java.net.InetAddress;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaSender implements Sender {

  static Logger logger = LoggerFactory.getLogger(KafkaSender.class);

  private static String TOPIC = null;
  private Producer<String, String> producer = null;
  ExecutorService executorService = null;
  static Properties props = null;
  public static final String COREPOOLSIZE_KEY = "corePoolSize";
  public static final String MAXPOOLSIZE_KEY = "maxPoolSize";
  public static final String KEEPALIVETIME_KEY = "keepAliveTime";
  public static final String QUEUESIZE_KEY = "queueSize";



  @Override
  public void init(String config) {
    try {
      props = new Properties();
      ClassLoader cL = Thread.currentThread().getContextClassLoader();
      if (cL == null) {
        cL = KafkaSender.class.getClassLoader();
      }
      props.load(cL.getResourceAsStream(config));
    } catch (IOException e) {
      logger.error("init kafka producer failed.", e);
      throw new RuntimeException("init kafka producer failed.", e.getCause());
    }
    producer = getKafkaProducer();
    int corePoolSize = 1;
    int maxPoolSize = 4;
    long keepAliveTime = 60L;
    int queueSize = 100000;
    try {
      if (props.get(COREPOOLSIZE_KEY) != null) {
        corePoolSize = Integer.parseInt((String) props.get(COREPOOLSIZE_KEY));
      }
      if (props.get(MAXPOOLSIZE_KEY) != null) {
        maxPoolSize = Integer.parseInt((String) props.get(MAXPOOLSIZE_KEY));
      }
      if (props.get(KEEPALIVETIME_KEY) != null) {
        keepAliveTime = Long.parseLong((String) props.get(KEEPALIVETIME_KEY));
      }
      if (props.get(QUEUESIZE_KEY) != null) {
        queueSize = Integer.parseInt((String) props.get(QUEUESIZE_KEY));
      }
    }catch (Exception e){
      logger.error("init ThreadPoolExecutor param failed.",e);
    }
    executorService = new ThreadPoolExecutor(corePoolSize,
        maxPoolSize,
        keepAliveTime, TimeUnit.MILLISECONDS, new LinkedBlockingDeque<Runnable>(queueSize),
        new ThreadFactory() {
          private final AtomicInteger threadNumber = new AtomicInteger(1);

          public Thread newThread(Runnable r) {
            Thread t = new Thread(r, "KafkaSender" + threadNumber.getAndIncrement());
            t.setDaemon(true);
            return t;
          }
        }, new ThreadPoolExecutor.DiscardPolicy());
  }

  @Override
  public void sendMsg(final String msg) {
    logger.debug("start to send msg:{},{}", msg, TOPIC);
    executorService.submit(new Runnable() {
      @Override
      public void run() {
        producer.send(new ProducerRecord<String, String>(TOPIC, msg));
      }
    });
  }

  @Override
  public String name() {
    return "kafka";
  }

  public static Producer getKafkaProducer() {
    Producer<String, String> producer;

    TOPIC = (String) props.get("topic");
    if (TOPIC == null) {
      logger.error("topic can not be null");
      throw new RuntimeException("topic can not be null");
    }

    producer = new org.apache.kafka.clients.producer.KafkaProducer(props);
    return producer;
  }
}
