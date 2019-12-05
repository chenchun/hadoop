package com.tencent.mdfs.nnproxy.impl;

import com.google.protobuf.BlockingService;

import com.tencent.mdfs.nnproxy.VnnHandler;
import com.tencent.mdfs.nnproxy.security.RouterSecurityManager;
import com.tencent.mdfs.util.VnnConfigUtil;
import java.io.IOException;
import java.lang.reflect.Proxy;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.protocol.proto.ClientNamenodeProtocolProtos;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolPB;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolServerSideTranslatorPB;
import org.apache.hadoop.ipc.ProtobufRpcEngine;
import org.apache.hadoop.ipc.RPC;
import org.apache.log4j.LogManager;
import org.apache.log4j.Logger;


public class CloudHdfsServer {

  private RPC.Server clientRpcServer;

  private static final Logger LOGGER = LogManager.getLogger(CloudHdfsServer.class);
  public final RouterSecurityManager securityManager;

  public CloudHdfsServer(final Configuration conf) throws IOException {
    LOGGER.info("CloudHdfsServer init ");
    this.securityManager = new RouterSecurityManager(conf);
    RPC.setProtocolEngine(conf, ClientNamenodeProtocolPB.class,
        ProtobufRpcEngine.class);
    ClientProtocol serverSideClientProtocol = new MigServerSideClientProtocolImpl(conf, securityManager);
    VnnHandler vnnHandler = new VnnHandler(serverSideClientProtocol);
    ClientProtocol clientProtocolProxy = (ClientProtocol)Proxy.newProxyInstance(
        ClientProtocol.class.getClassLoader(),
        serverSideClientProtocol.getClass().getInterfaces(),vnnHandler);

    ClientNamenodeProtocolServerSideTranslatorPB
        clientProtocolServerTranslator = new ClientNamenodeProtocolServerSideTranslatorPB(
        clientProtocolProxy);

    BlockingService clientNNPbService = ClientNamenodeProtocolProtos.ClientNamenodeProtocol.
        newReflectiveBlockingService(clientProtocolServerTranslator);

    this.clientRpcServer = new RPC.Builder(conf)
        .setProtocol(
            ClientNamenodeProtocolPB.class)
        .setInstance(clientNNPbService)
        .setBindAddress(VnnConfigUtil.getNameNodeServerAddr())
        .setPort(VnnConfigUtil.getNameNodeServerPort())
        .setNumHandlers(VnnConfigUtil.getHandlerNum())
        .setVerbose(false)
        .setSecretManager(securityManager.getSecretManager())
        .build();
    LOGGER.info("CloudHdfsServer init ok ");
  }

  public void start() {
    try {
      this.securityManager.start();
      this.clientRpcServer.start();
      System.out.println("CloudHdfsServer started");
      LOGGER.info(" ====== CloudHdfsServer start done =====");
    } catch (Exception e) {
      e.printStackTrace();
    }
  }
}
