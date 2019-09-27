package org.apache.hadoop.security.authorize;

import com.tencent.tdw.security.authentication.AuthorizationDelegationProvider;
import com.tencent.tdw.security.authentication.ImpersonationProvider;
import com.tencent.tdw.security.authentication.service.SecureService;
import com.tencent.tdw.security.authentication.service.SecureServiceFactory;
import com.tencent.tdw.security.utils.PropertiesUtils;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.TokenIdentifier;
import org.apache.hadoop.security.token.TqTokenIdentifier;

import java.util.List;
import java.util.Set;

public class RemoteConfigureImpersonationProvider extends DefaultImpersonationProvider {
  private static final Log LOG =
      LogFactory.getLog(RemoteConfigureImpersonationProvider.class);
  private SecureService secureService;
  private ImpersonationProvider impersonationProvider;
  private AuthorizationDelegationProvider authorizationDelegationProvider;
  private boolean initialized = false;
  private boolean enable = PropertiesUtils.getPropertyValueOrDefault("tq.remote.impersonation.enable",
      true);


  @Override
  public void init(String configurationPrefix) {
    super.init(configurationPrefix);
    try {
      this.secureService = SecureServiceFactory.getDefault();
      this.impersonationProvider =
          SecureServiceFactory.getImpersonationProvider(SecureServiceFactory.getDefault());
      this.authorizationDelegationProvider =
          SecureServiceFactory.getAuthorizationDelegationProvider(SecureServiceFactory.getDefault());
      this.impersonationProvider.start();
      this.initialized = true;
    } catch (Exception e) {
      LOG.error("Failed to init..", e);
    }
  }

  @Override
  public void authorize(UserGroupInformation user, String remoteAddress) throws AuthorizationException {
    if (initialized && enable) {
      UserGroupInformation realUser = user.getRealUser();
      if (realUser == null) {
        return;
      }
      List<String> groups = user.getGroups();
      Set<TokenIdentifier> identifiers = user.getTokenIdentifiers();
      if (identifiers != null) {
        for (TokenIdentifier identifier : identifiers) {
          if (identifier instanceof TqTokenIdentifier
              && TqTokenIdentifier.AUTHORIZED_KIND.equals(((TqTokenIdentifier) identifier).getRealKind())) {
            try {
              authorizationDelegationProvider.validateAndReturnDelegationGroups(realUser.getShortUserName(),
                  user.getShortUserName());
              return;
            } catch (com.tencent.tdw.security.authentication.AuthorizationException e) {
              throw new AuthorizationException(e);
            }
          }
        }
      }
      try {
        impersonationProvider.authorize(realUser.getShortUserName(), user.getShortUserName(), groups, remoteAddress);
        return;
      } catch (com.tencent.tdw.security.authentication.AuthorizationException e) {
        throw new AuthorizationException(e);
      }
    }
    super.authorize(user, remoteAddress);
  }
}
