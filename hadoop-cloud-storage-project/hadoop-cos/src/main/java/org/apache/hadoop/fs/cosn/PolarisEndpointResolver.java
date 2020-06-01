/**
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at
 *
 * <p>http://www.apache.org/licenses/LICENSE-2.0
 *
 * <p>Unless required by applicable law or agreed to in writing, software distributed under the
 * License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.fs.cosn;

import com.qcloud.cos.endpoint.EndpointResolver;
import com.tencent.polaris.api.core.ConsumerAPI;
import com.tencent.polaris.api.exception.PolarisException;
import com.tencent.polaris.api.rpc.GetOneInstanceRequest;
import com.tencent.polaris.api.rpc.InstancesResponse;
import com.tencent.polaris.factory.api.APIFactory;
import com.tencent.polaris.factory.config.ConfigurationImpl;
import com.tencent.polaris.factory.config.consumer.ConsumerConfigImpl;
import com.tencent.polaris.factory.config.consumer.LocalCacheConfigImpl;

import java.util.Arrays;

public class PolarisEndpointResolver implements EndpointResolver {

  private String address;
  private ConsumerAPI consumer;

  public PolarisEndpointResolver(String address, String polarisDir) {
    super();
    this.address = address;
    ConfigurationImpl configuration = new ConfigurationImpl();
    configuration.setDefault();
    LocalCacheConfigImpl localCache = new LocalCacheConfigImpl();
    localCache.setPersistDir(polarisDir);
    ConsumerConfigImpl consumerConfig = new ConsumerConfigImpl();
    consumerConfig.setLocalCache(localCache);
    configuration.setConsumer(consumerConfig);
    configuration
        .getGlobal()
        .getServerConnector()
        .setAddresses(Arrays.asList(new String[] {"polaris-discover.oa.com:8090"}));
    consumer = null;
    try {
      consumer = APIFactory.createConsumerAPIByConfig(configuration);
    } catch (PolarisException e) {
      e.printStackTrace();
    }
  }

  @Override
  public String resolveGeneralApiEndpoint(String endpoint) {

    GetOneInstanceRequest getOneInstanceRequest = new GetOneInstanceRequest();
    getOneInstanceRequest.setNamespace("Production");
    getOneInstanceRequest.setService(this.address);
    InstancesResponse instancesResponse = null;
    try {
      instancesResponse = consumer.getOneInstance(getOneInstanceRequest);
    } catch (PolarisException e) {
      e.printStackTrace();
    }
    return instancesResponse.getInstances()[0].getHost()
        + ":"
        + instancesResponse.getInstances()[0].getPort();
  }

  @Override
  public String resolveGetServiceApiEndpoint(String arg0) {
    return "service.cos.myqcloud.com";
  }
}
