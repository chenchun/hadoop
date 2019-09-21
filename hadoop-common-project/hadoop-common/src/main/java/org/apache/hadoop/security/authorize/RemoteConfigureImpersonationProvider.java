package org.apache.hadoop.security.authorize;

import com.tencent.tdw.security.authentication.ImpersonationProvider;
import com.tencent.tdw.security.authentication.service.SecureServiceFactory;
import org.apache.hadoop.security.UserGroupInformation;

import java.util.Arrays;
import java.util.List;

public class RemoteConfigureImpersonationProvider extends DefaultImpersonationProvider {
  private ImpersonationProvider impersonationProvider =
      SecureServiceFactory.getImpersonationProvider(SecureServiceFactory.getDefault());

  @Override
  public void init(String configurationPrefix) {
    super.init(configurationPrefix);
    impersonationProvider.start();
  }

  @Override
  public void authorize(UserGroupInformation user, String remoteAddress) throws AuthorizationException {
    super.authorize(user, remoteAddress);
    UserGroupInformation realUser = user.getRealUser();
    if (realUser == null) {
      return;
    }
    List<String> groups = Arrays.asList(user.getGroupNames());
    try {
      impersonationProvider.authorize(realUser.getShortUserName(), user.getShortUserName(), groups, remoteAddress);
    } catch (com.tencent.tdw.security.authentication.AuthorizationException e) {
      throw new AuthorizationException(e);
    }
  }
}
