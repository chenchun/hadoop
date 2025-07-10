/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.security.token.delegation;


import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.locks.ReentrantReadWriteLock;
import javax.crypto.SecretKey;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.classification.InterfaceAudience;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.metrics2.util.Metrics2Util.NameValuePair;
import org.apache.hadoop.metrics2.util.Metrics2Util.TopN;
import org.apache.hadoop.security.AbstractAuthTokenDelegationManager;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.AuthConfigureHolder;
import org.apache.hadoop.security.HadoopKerberosName;
import org.apache.hadoop.security.PullRetryException;
import org.apache.hadoop.security.token.SecretManager;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.util.Daemon;
import org.apache.hadoop.util.Time;

import com.google.common.base.Preconditions;
import com.tencent.tdw.security.beans.TokenInformation;

@InterfaceAudience.Public
public abstract 
class AbstractDelegationTokenSecretManager<TokenIdent 
extends AbstractDelegationTokenIdentifier> 
   extends SecretManager<TokenIdent> {
  private static final Log LOG = LogFactory
      .getLog(AbstractDelegationTokenSecretManager.class);
  private static final String FAKE = "THIS_IS_FAKE";

  private String formatTokenId(TokenIdent id) {
    return "(" + id + ")";
  }

  /** 
   * Cache of currently valid tokens, mapping from DelegationTokenIdentifier 
   * to DelegationTokenInformation. Protected by this object lock.
   */
  protected final Map<TokenIdent, DelegationTokenInformation> currentTokens 
    = new ConcurrentHashMap<>();

  /**
   * Map of token real owners to its token count. This is used to generate
   * metrics of top users by owned tokens.
   */
  protected final Map<String, Long> tokenOwnerStats
    = new ConcurrentHashMap<>();

  /**
   * Sequence number to create DelegationTokenIdentifier.
   * Protected by this object lock.
   */
  protected int delegationTokenSequenceNumber = 0;
  
  /**
   * Access to allKeys is protected by this object lock
   */
  protected final Map<Integer, DelegationKey> allKeys
    = new ConcurrentHashMap<>();
  
  /**
   * Access to currentId is protected by this object lock.
   */
  protected int currentId = 0;
  /**
   * Access to currentKey is protected by this object lock
   */
  private DelegationKey currentKey;

  private final long keyUpdateInterval;
  private final long tokenMaxLifetime;
  private final long tokenRemoverScanInterval;
  private final long tokenRenewInterval;
  /**
   * Whether to store a token's tracking ID in its TokenInformation.
   * Can be overridden by a subclass.
   */
  protected boolean storeTokenTrackingId;
  private Thread tokenRemoverThread;
  protected volatile boolean running;

  /**
   * If the delegation token update thread holds this lock, it will
   * not get interrupted.
   */
  protected Object noInterruptsLock = new Object();

  private final ReentrantReadWriteLock apiLock = new ReentrantReadWriteLock(true);

  protected UnionDelegationTokenManager<TokenIdent> unionDelegationTokenManager;

  /**
   * Create a secret manager
   * @param delegationKeyUpdateInterval the number of milliseconds for rolling
   *        new secret keys.
   * @param delegationTokenMaxLifetime the maximum lifetime of the delegation
   *        tokens in milliseconds
   * @param delegationTokenRenewInterval how often the tokens must be renewed
   *        in milliseconds
   * @param delegationTokenRemoverScanInterval how often the tokens are scanned
   *        for expired tokens in milliseconds
   */
  public AbstractDelegationTokenSecretManager(long delegationKeyUpdateInterval,
      long delegationTokenMaxLifetime, long delegationTokenRenewInterval,
      long delegationTokenRemoverScanInterval) {
   this(delegationKeyUpdateInterval, delegationTokenMaxLifetime,
       delegationTokenRenewInterval,delegationTokenRemoverScanInterval, null);
  }

  /**
   * Create a secret manager
   * @param delegationKeyUpdateInterval the number of milliseconds for rolling
   *        new secret keys.
   * @param delegationTokenMaxLifetime the maximum lifetime of the delegation
   *        tokens in milliseconds
   * @param delegationTokenRenewInterval how often the tokens must be renewed
   *        in milliseconds
   * @param delegationTokenRemoverScanInterval how often the tokens are scanned
   *        for expired tokens in milliseconds
   */
  public AbstractDelegationTokenSecretManager(long delegationKeyUpdateInterval,
      long delegationTokenMaxLifetime, long delegationTokenRenewInterval,
      long delegationTokenRemoverScanInterval, UnionDelegationTokenManager<TokenIdent> unionDelegationTokenManager) {
    this.keyUpdateInterval = delegationKeyUpdateInterval;
    this.tokenMaxLifetime = delegationTokenMaxLifetime;
    this.tokenRenewInterval = delegationTokenRenewInterval;
    this.tokenRemoverScanInterval = delegationTokenRemoverScanInterval;
    this.storeTokenTrackingId = false;
    this.unionDelegationTokenManager = unionDelegationTokenManager;
  }

  /** should be called before this object is used */
  public void startThreads() throws IOException {
    Preconditions.checkState(!running);
    updateCurrentKey();
    this.apiLock.writeLock().lock();
    try {
      running = true;
      tokenRemoverThread = new Daemon(new ExpiredTokenRemover());
      tokenRemoverThread.start();
      if (isUnionTokenEnable()) {
        unionDelegationTokenManager.startThreads();
      }
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }
  
  /**
   * Reset all data structures and mutable state.
   */
  public void reset() {
    this.apiLock.writeLock().lock();
    try {
      setCurrentKeyId(0);
      allKeys.clear();
      setDelegationTokenSeqNum(0);
      currentTokens.clear();
      if (unionDelegationTokenManager != null) {
        unionDelegationTokenManager.clearGlobalToken();
      }
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }

  /**
   * Total count of active delegation tokens.
   */
  public long getCurrentTokensSize() {
    return currentTokens.size();
  }

  /** 
   * Add a previously used master key to cache (when NN restarts), 
   * should be called before activate(). 
   * */
  public void addKey(DelegationKey key) throws IOException {
    if (running) // a safety check
      throw new IOException("Can't add delegation key to a running SecretManager.");
    this.apiLock.writeLock().lock();
    try {
      if (key.getKeyId() > getCurrentKeyId()) {
        setCurrentKeyId(key.getKeyId());
      }
      allKeys.put(key.getKeyId(), key);
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }

  public DelegationKey[] getAllKeys() {
    this.apiLock.readLock().lock();
    try {
      return allKeys.values().toArray(new DelegationKey[0]);
    } finally {
      this.apiLock.readLock().unlock();
    }
  }

  // HDFS
  protected void logUpdateMasterKey(DelegationKey key) throws IOException {
    return;
  }

  // HDFS
  protected void logExpireToken(TokenIdent ident) throws IOException {
    return;
  }

  // RM
  protected void storeNewMasterKey(DelegationKey key) throws IOException {
    return;
  }

  // RM
  protected void removeStoredMasterKey(DelegationKey key) {
    return;
  }

  // RM
  protected void storeNewToken(TokenIdent ident, long renewDate) throws IOException{
    return;
  }

  // RM
  protected void removeStoredToken(TokenIdent ident) throws IOException {
    if (isUnionTokenEnable() && ident.isUnion()) {
      unionDelegationTokenManager.cancelToken(ident.getId());
    }
  }
  // RM
  protected void updateStoredToken(TokenIdent ident, long renewDate) throws IOException {
    return;
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected int getCurrentKeyId() {
    this.apiLock.readLock().lock();
    try {
      return currentId;
    } finally {
      this.apiLock.readLock().unlock();
    }
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected int incrementCurrentKeyId() {
    this.apiLock.writeLock().lock();
    try {
      return ++currentId;
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected void setCurrentKeyId(int keyId) {
    this.apiLock.writeLock().lock();
    try {
      currentId = keyId;
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected int getDelegationTokenSeqNum() {
    this.apiLock.readLock().lock();
    try {
      return delegationTokenSequenceNumber;
    } finally {
      this.apiLock.readLock().unlock();
    }
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected int incrementDelegationTokenSeqNum() {
    this.apiLock.writeLock().lock();
    try {
      return ++delegationTokenSequenceNumber;
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected void setDelegationTokenSeqNum(int seqNum) {
    this.apiLock.writeLock().lock();
    try {
      delegationTokenSequenceNumber = seqNum;
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected DelegationKey getDelegationKey(int keyId) {
    return allKeys.get(keyId);
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected void storeDelegationKey(DelegationKey key) throws IOException {
    allKeys.put(key.getKeyId(), key);
    storeNewMasterKey(key);
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected void updateDelegationKey(DelegationKey key) throws IOException {
    allKeys.put(key.getKeyId(), key);
  }

  protected DelegationTokenInformation getTokenInfo(TokenIdent ident, boolean withInnerRetry) {
    DelegationTokenInformation tokenInformation = null;
    if (ident.isUnion() && isUnionTokenEnable()) {
      TokenInformation globalTokenInfo = unionDelegationTokenManager.getToken(ident.getId(),
                unionDelegationTokenManager.getConverter().toId(ident), withInnerRetry);
      if (globalTokenInfo != null) {
        // already get token from remote db, clear local token cache.
        currentTokens.remove(ident);
        tokenInformation = unionDelegationTokenManager.getConverter().toInfo(globalTokenInfo);
      } else {
        LOG.warn("Cannot get global info for " + ident);
      }
    } else {
      tokenInformation = currentTokens.get(ident);
    }
    return tokenInformation;
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected DelegationTokenInformation getTokenInfo(TokenIdent ident) {
    return getTokenInfo(ident, true);
  }

  protected DelegationTokenInformation getTokenFromCache(TokenIdent ident) {
    if (ident.isUnion() && isUnionTokenEnable()) {
      AbstractAuthTokenDelegationManager.GlobalToken token = unionDelegationTokenManager.getCacheToken(ident.getId());
      if (token != null && token.getTokenInfo() != null) {
        return unionDelegationTokenManager.getConverter().toInfo(token.getTokenInfo());
      }
      return null;
    }
    return currentTokens.get(ident);
  }

  /**
   * This method is used to store fake token which id has been checked.
   * Then the following accessing to the token id will not fall back to
   * retry as retrying is very slow and expensive.
   * @param ident
   */
  protected void storeFakeToken(TokenIdent ident) {
    if (ident.isUnion() && isUnionTokenEnable()) {
      AbstractAuthTokenDelegationManager.GlobalToken globalToken =
              new AbstractAuthTokenDelegationManager.GlobalToken(unionDelegationTokenManager.getConverter().toId(ident),
                      new TokenInformation(-1, "", "", FAKE));
      unionDelegationTokenManager.storeCacheToken(ident.getId(), globalToken);
    }
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected void storeToken(TokenIdent ident,
      DelegationTokenInformation tokenInfo) throws IOException {
    // if only remote recovery, then don't use local cache currentTokens to store.
    storeTokenToCache(ident, tokenInfo);

    addTokenForOwnerStats(ident);
    storeNewToken(ident, tokenInfo.getRenewDate());
  }

  protected void storeTokenToCache(TokenIdent ident,
                                 DelegationTokenInformation tokenInfo) {
    if (isUnionTokenEnable() && ident.isUnion()) {
      AbstractAuthTokenDelegationManager.GlobalToken globalToken =
              new AbstractAuthTokenDelegationManager.GlobalToken(
                      unionDelegationTokenManager.getConverter().toId(ident),
                      unionDelegationTokenManager.getConverter().toInfo(tokenInfo));
      unionDelegationTokenManager.storeCacheToken(ident.getId(), globalToken);
    } else {
      currentTokens.put(ident, tokenInfo);
    }
  }


  public void storeTokenFromFile(TokenIdent ident,
                            DelegationTokenInformation tokenInfo) throws IOException {
    if (getTokenInfo(ident) == null) {
      storeTokenToCache(ident, tokenInfo);
      addTokenForOwnerStats(ident);
      storeNewToken(ident, tokenInfo.getRenewDate());
    } else {
      LOG.warn("storeTokenFromFile ident exists in memory " + ident);
    }
  }

  /**
   * For subclasses externalizing the storage, for example Zookeeper
   * based implementations
   */
  protected void updateToken(TokenIdent ident,
      DelegationTokenInformation tokenInfo) throws IOException {
    storeTokenToCache(ident, tokenInfo);
    updateStoredToken(ident, tokenInfo.getRenewDate());
    if (isUnionTokenEnable() && ident.isUnion()) {
      unionDelegationTokenManager.updateToken(
          ident.getId(), unionDelegationTokenManager.getConverter().toInfo(tokenInfo));
    }
  }

  /**
   * This method is intended to be used for recovering persisted delegation
   * tokens. Tokens that have an unknown <code>DelegationKey</code> are
   * marked as expired and automatically cleaned up.
   * This method must be called before this secret manager is activated (before
   * startThreads() is called)
   * @param identifier identifier read from persistent storage
   * @param renewDate token renew time
   * @throws IOException
   */
  public void addPersistedDelegationToken(
      TokenIdent identifier, long renewDate) throws IOException {
    if (running) {
      // a safety check
      throw new IOException(
          "Can't add persisted delegation token to a running SecretManager.");
    }
    this.apiLock.writeLock().lock();
    try {

      int keyId = identifier.getMasterKeyId();
      DelegationKey dKey = allKeys.get(keyId);
      byte[] password = null;
      if (dKey == null) {
        LOG.warn("No KEY found for persisted identifier, expiring stored token "
                + formatTokenId(identifier));
        // make sure the token is expired
        renewDate = 0L;
      } else {
        password = createPassword(identifier.getBytes(), dKey.getKey());
      }
      if (identifier.getSequenceNumber() > getDelegationTokenSeqNum()) {
        setDelegationTokenSeqNum(identifier.getSequenceNumber());
      }
      if (getTokenFromCache(identifier) == null) {
        storeTokenToCache(identifier, new DelegationTokenInformation(renewDate,
                password, getTrackingIdIfEnabled(identifier)));
        addTokenForOwnerStats(identifier);
      } else if (!identifier.isUnion()) {
        throw new IOException("Same delegation token being added twice: "
                + formatTokenId(identifier));
      }
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }

  /** 
   * Update the current master key 
   * This is called once by startThreads before tokenRemoverThread is created, 
   * and only by tokenRemoverThread afterwards.
   */
  private void updateCurrentKey() throws IOException {
    LOG.info("Updating the current master key for generating delegation tokens");
    /* Create a new currentKey with an estimated expiry date. */
    int newCurrentId;
    newCurrentId = incrementCurrentKeyId();
    DelegationKey newKey = new DelegationKey(newCurrentId, System
        .currentTimeMillis()
        + keyUpdateInterval + tokenMaxLifetime, generateSecret());
    //Log must be invoked outside the lock on 'this'
    logUpdateMasterKey(newKey);
    this.apiLock.writeLock().lock();
    try {
      currentKey = newKey;
      storeDelegationKey(currentKey);
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }
  
  /** 
   * Update the current master key for generating delegation tokens 
   * It should be called only by tokenRemoverThread.
   */
  void rollMasterKey() throws IOException {
    this.apiLock.writeLock().lock();
    try {
      removeExpiredKeys();
      /* set final expiry date for retiring currentKey */
      currentKey.setExpiryDate(Time.now() + tokenMaxLifetime);
      /*
       * currentKey might have been removed by removeExpiredKeys(), if
       * updateMasterKey() isn't called at expected interval. Add it back to
       * allKeys just in case.
       */
      updateDelegationKey(currentKey);
    } finally {
      this.apiLock.writeLock().unlock();
    }
    updateCurrentKey();
  }

  private void removeExpiredKeys() {
    this.apiLock.writeLock().lock();
    try {
      long now = Time.now();
      for (Iterator<Map.Entry<Integer, DelegationKey>> it = allKeys.entrySet()
              .iterator(); it.hasNext(); ) {
        Map.Entry<Integer, DelegationKey> e = it.next();
        if (e.getValue().getExpiryDate() < now) {
          it.remove();
          // ensure the tokens generated by this current key can be recovered
          // with this current key after this current key is rolled
          if(!e.getValue().equals(currentKey))
            removeStoredMasterKey(e.getValue());
        }
      }
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }
  
  @Override
  protected byte[] createPassword(TokenIdent identifier) {
    this.apiLock.writeLock().lock();
    try {
      int sequenceNum;
      long now = Time.now();
      long renewDate = now + tokenRenewInterval;
      sequenceNum = incrementDelegationTokenSeqNum();
      identifier.setIssueDate(now);
      identifier.setMaxDate(now + tokenMaxLifetime);
      identifier.setMasterKeyId(currentKey.getKeyId());
      identifier.setSequenceNumber(sequenceNum);
      byte[] password;
      DelegationTokenInformation tokenInfo;
      if (isUnionTokenEnable() && AuthConfigureHolder.isUnionTokenEnable()) {
        long globalId = unionDelegationTokenManager.getNextId();
        identifier.setId(globalId);
        password = createPassword(identifier.getBytes(), currentKey.getKey());
        tokenInfo = new DelegationTokenInformation(renewDate, password,
                getTrackingIdIfEnabled(identifier));
        boolean isSuccess = unionDelegationTokenManager.pushToken(globalId,
                unionDelegationTokenManager.getConverter().toId(identifier),
                unionDelegationTokenManager.getConverter().toInfo(tokenInfo));
        if (!isSuccess) {
          LOG.warn(formatTokenId(identifier) + " is not pushed into token service");
        }
      } else {
        password = createPassword(identifier.getBytes(), currentKey.getKey());
        tokenInfo = new DelegationTokenInformation(renewDate, password,
                getTrackingIdIfEnabled(identifier));
      }
      LOG.info("Creating password for identifier: " + formatTokenId(identifier)
              + ", currentKey: " + currentKey.getKeyId());
      try {
        storeToken(identifier, tokenInfo);
      } catch (IOException ioe) {
        LOG.error("Could not store token " + formatTokenId(identifier) + "!!",
                ioe);
      }
      return password;
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }
  


  /**
   * Find the DelegationTokenInformation for the given token id, and verify that
   * if the token is expired. Note that this method should be called with 
   * acquiring the secret manager's monitor.
   */
  protected DelegationTokenInformation checkToken(TokenIdent identifier)
      throws InvalidToken {
    assert Thread.holdsLock(this);
    DelegationTokenInformation info = getTokenInfo(identifier, false);
    if (info == null) {
      String errorMsg = "token " + formatTokenId(identifier)
              + " can't be found in cache";
      LOG.error(errorMsg);
      throw new InvalidToken(errorMsg);
    }

    if (info.getRenewDate() == -1) {
      String errorMsg = "token " + formatTokenId(identifier)
              + " was checked before and can't be found in cache";
      LOG.error(errorMsg);
      throw new InvalidToken(errorMsg);
    }

    long now = Time.now();
    if (info.getRenewDate() < now) {
      throw new InvalidToken("token " + formatTokenId(identifier) + " is " +
          "expired, current time: " + Time.formatTime(now) +
          " expected renewal time: " + Time.formatTime(info.getRenewDate()));
    }
    return info;
  }
  
  @Override
  public byte[] retrievePassword(TokenIdent identifier)
      throws InvalidToken {
    int count = 0;
    while (count < 5) {
      try {
        this.apiLock.readLock().lock();
        try {
          return checkToken(identifier).getPassword();
        } finally {
          this.apiLock.readLock().unlock();
        }
      } catch (PullRetryException ex) {
        LOG.warn("Got pull exception, retry " +  count + " time(s)");
      }
      try {
        TimeUnit.MILLISECONDS.sleep(AuthConfigureHolder.getUnionTokenAsyncInterval());
      } catch (Exception ignored) {}
      count += 1;
    }
    // add to cache for stopping further retrying
    storeFakeToken(identifier);

    String errorMsg = "token " + formatTokenId(identifier)
            + " can't be found in cache";
    LOG.error(errorMsg);
    throw new InvalidToken(errorMsg);
  }

  protected String getTrackingIdIfEnabled(TokenIdent ident) {
    if (storeTokenTrackingId) {
      return ident.getTrackingId();
    }
    return null;
  }

  public String getTokenTrackingId(TokenIdent identifier) {
    this.apiLock.readLock().lock();
    try {
      DelegationTokenInformation info = getTokenInfo(identifier);
      if (info == null) {
        return null;
      }
      return info.getTrackingId();
    } finally {
      this.apiLock.readLock().unlock();
    }
  }

  /**
   * Verifies that the given identifier and password are valid and match.
   * @param identifier Token identifier.
   * @param password Password in the token.
   * @throws InvalidToken
   */
  public void verifyToken(TokenIdent identifier, byte[] password)
      throws InvalidToken {
    this.apiLock.readLock().lock();
    try {
      byte[] storedPassword = retrievePassword(identifier);
      if (!MessageDigest.isEqual(password, storedPassword)) {
        throw new InvalidToken("token " + formatTokenId(identifier)
                + " is invalid, password doesn't match");
      }
    } finally {
      this.apiLock.readLock().unlock();
    }
  }
  
  /**
   * Renew a delegation token.
   * @param token the token to renew
   * @param renewer the full principal name of the user doing the renewal
   * @return the new expiration time
   * @throws InvalidToken if the token is invalid
   * @throws AccessControlException if the user can't renew token
   */
  public long renewToken(Token<TokenIdent> token,
                         String renewer) throws InvalidToken, IOException {
    this.apiLock.writeLock().lock();
    try {
      ByteArrayInputStream buf = new ByteArrayInputStream(token.getIdentifier());
      DataInputStream in = new DataInputStream(buf);
      TokenIdent id = createIdentifier();
      id.readFields(in);
      LOG.info("Token renewal for identifier: " + formatTokenId(id)
              + "; total currentTokens " + currentTokens.size());

      long now = Time.now();
      if (id.getMaxDate() < now) {
        throw new InvalidToken(renewer + " tried to renew an expired token "
                + formatTokenId(id) + " max expiration date: "
                + Time.formatTime(id.getMaxDate())
                + " currentTime: " + Time.formatTime(now));
      }
      if ((id.getRenewer() == null) || (id.getRenewer().toString().isEmpty())) {
        throw new AccessControlException(renewer +
                " tried to renew a token " + formatTokenId(id)
                + " without a renewer");
      }
      if (!id.getRenewer().toString().equals(renewer)) {
        throw new AccessControlException(renewer
                + " tries to renew a token " + formatTokenId(id)
                + " with non-matching renewer " + id.getRenewer());
      }
      DelegationKey key = getDelegationKey(id.getMasterKeyId());
      if (key == null) {
        throw new InvalidToken("Unable to find master key for keyId="
                + id.getMasterKeyId()
                + " from cache. Failed to renew an unexpired token "
                + formatTokenId(id) + " with sequenceNumber="
                + id.getSequenceNumber());
      }
      byte[] password = createPassword(token.getIdentifier(), key.getKey());
      if (!MessageDigest.isEqual(password, token.getPassword())) {
        throw new AccessControlException(renewer
                + " is trying to renew a token "
                + formatTokenId(id) + " with wrong password");
      }
      long renewTime = Math.min(id.getMaxDate(), now + tokenRenewInterval);
      String trackingId = getTrackingIdIfEnabled(id);
      DelegationTokenInformation info = new DelegationTokenInformation(renewTime,
              password, trackingId);

      if (getTokenInfo(id) == null) {
        throw new InvalidToken("Renewal request for unknown token "
                + formatTokenId(id));
      }
      updateToken(id, info);
      return renewTime;
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }
  
  /**
   * Cancel a token by removing it from cache.
   * @return Identifier of the canceled token
   * @throws InvalidToken for invalid token
   * @throws AccessControlException if the user isn't allowed to cancel
   */
  public TokenIdent cancelToken(Token<TokenIdent> token,
      String canceller) throws IOException {
    this.apiLock.writeLock().lock();
    try {

      ByteArrayInputStream buf = new ByteArrayInputStream(token.getIdentifier());
      DataInputStream in = new DataInputStream(buf);
      TokenIdent id = createIdentifier();
      id.readFields(in);
      LOG.info("Token cancellation requested for identifier: "
              + formatTokenId(id));

      if (id.getUser() == null) {
        throw new InvalidToken("Token with no owner " + formatTokenId(id));
      }
      String owner = id.getUser().getUserName();
      Text renewer = id.getRenewer();
      HadoopKerberosName cancelerKrbName = new HadoopKerberosName(canceller);
      String cancelerShortName = cancelerKrbName.getShortName();
      if (!canceller.equals(owner)
              && (renewer == null || renewer.toString().isEmpty() || !cancelerShortName
              .equals(renewer.toString()))) {
        throw new AccessControlException(canceller
                + " is not authorized to cancel the token " + formatTokenId(id));
      }
      DelegationTokenInformation info = currentTokens.remove(id);
      if (info == null && !id.isUnion()) {
        throw new InvalidToken("Token not found " + formatTokenId(id));
      }
      removeStoredToken(id);
      removeTokenForOwnerStats(id);
      return id;
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }
  
  /**
   * Convert the byte[] to a secret key
   * @param key the byte[] to create the secret key from
   * @return the secret key
   */
  public static SecretKey createSecretKey(byte[] key) {
    return SecretManager.createSecretKey(key);
  }

  /** Class to encapsulate a token's renew date and password. */
  public static class DelegationTokenInformation {
    long renewDate;
    byte[] password;
    String trackingId;

    public DelegationTokenInformation(long renewDate, byte[] password) {
      this(renewDate, password, null);
    }

    public DelegationTokenInformation(long renewDate, byte[] password,
        String trackingId) {
      this.renewDate = renewDate;
      this.password = password;
      this.trackingId = trackingId;
    }
    /** returns renew date */
    public long getRenewDate() {
      return renewDate;
    }
    /** returns password */
    byte[] getPassword() {
      return password;
    }
    /** returns tracking id */
    public String getTrackingId() {
      return trackingId;
    }
  }
  
  /** Remove expired delegation tokens from cache */
  private void removeExpiredToken() throws IOException {
    long now = Time.now();
    Set<TokenIdent> expiredTokens = new HashSet<TokenIdent>();
    this.apiLock.writeLock().lock();
    try {
      Iterator<Map.Entry<TokenIdent, DelegationTokenInformation>> i =
          currentTokens.entrySet().iterator();
      while (i.hasNext()) {
        Map.Entry<TokenIdent, DelegationTokenInformation> entry = i.next();
        long renewDate = entry.getValue().getRenewDate();
        if (renewDate < now) {
          expiredTokens.add(entry.getKey());
          removeTokenForOwnerStats(entry.getKey());
          i.remove();
        }
      }
    } finally {
      this.apiLock.writeLock().unlock();
    }
    // don't hold lock on 'this' to avoid edit log updates blocking token ops
    logExpireTokens(expiredTokens);
  }

  protected void logExpireTokens(
      Collection<TokenIdent> expiredTokens) throws IOException {
    for (TokenIdent ident : expiredTokens) {
      logExpireToken(ident);
      LOG.info("Removing expired token " + formatTokenId(ident));
      removeStoredToken(ident);
    }
  }

  public void stopThreads() {
    if (LOG.isDebugEnabled())
      LOG.debug("Stopping expired delegation token remover thread");
    running = false;
    
    if (tokenRemoverThread != null) {
      synchronized (noInterruptsLock) {
        tokenRemoverThread.interrupt();
      }
      try {
        tokenRemoverThread.join();
      } catch (InterruptedException e) {
        throw new RuntimeException(
            "Unable to join on token removal thread", e);
      }
    }
    if (isUnionTokenEnable()) {
      unionDelegationTokenManager.stopThreads();
    }
  }
  
  /**
   * is secretMgr running
   * @return true if secret mgr is running
   */
  public boolean isRunning() {
    return running;
  }

  private class ExpiredTokenRemover extends Thread {
    private long lastMasterKeyUpdate;
    private long lastTokenCacheCleanup;

    @Override
    public void run() {
      LOG.info("Starting expired delegation token remover thread, "
          + "tokenRemoverScanInterval=" + tokenRemoverScanInterval
          / (60 * 1000) + " min(s)");
      try {
        while (running) {
          long now = Time.now();
          if (lastMasterKeyUpdate + keyUpdateInterval < now) {
            try {
              rollMasterKey();
              lastMasterKeyUpdate = now;
            } catch (IOException e) {
              LOG.error("Master key updating failed: ", e);
            }
          }
          if (lastTokenCacheCleanup + tokenRemoverScanInterval < now) {
            removeExpiredToken();
            lastTokenCacheCleanup = now;
          }
          try {
            Thread.sleep(Math.min(5000, keyUpdateInterval)); // 5 seconds
          } catch (InterruptedException ie) {
            LOG.error("ExpiredTokenRemover received " + ie);
          }
        }
      } catch (Throwable t) {
        LOG.error("ExpiredTokenRemover thread received unexpected exception", t);
        Runtime.getRuntime().exit(-1);
      }
    }
  }

  /**
   * Decode the token identifier. The subclass can customize the way to decode
   * the token identifier.
   * 
   * @param token the token where to extract the identifier
   * @return the delegation token identifier
   * @throws IOException
   */
  public TokenIdent decodeTokenIdentifier(Token<TokenIdent> token) throws IOException {
    return token.decodeIdentifier();
  }

  public void register(UnionDelegationTokenManager<TokenIdent> unionDelegationTokenManager) {
    Preconditions.checkState(!running);
    Preconditions.checkArgument(unionDelegationTokenManager != null);
    this.apiLock.writeLock().lock();
    try {
      this.unionDelegationTokenManager = unionDelegationTokenManager;
    } finally {
      this.apiLock.writeLock().unlock();
    }
  }
  
  public boolean isUnionTokenEnable(){
    return unionDelegationTokenManager != null;
  }

  /**
   * Return top token real owners list as well as the tokens count.
   *
   * @param n top number of users
   * @return map of owners to counts
   */
  public List<NameValuePair> getTopTokenRealOwners(int n) {
    n = Math.min(n, tokenOwnerStats.size());
    if (n == 0) {
      return new ArrayList<>();
    }

    TopN topN = new TopN(n);
    for (Map.Entry<String, Long> entry : tokenOwnerStats.entrySet()) {
      topN.offer(new NameValuePair(
          entry.getKey(), entry.getValue()));
    }

    List<NameValuePair> list = new ArrayList<>();
    while (!topN.isEmpty()) {
      list.add(topN.poll());
    }
    Collections.reverse(list);
    return list;
  }

  /**
   * Return the real owner for a token. If this is a token from a proxy user,
   * the real/effective user will be returned.
   *
   * @param id
   * @return real owner
   */
  private String getTokenRealOwner(TokenIdent id) {
    String realUser;
    if (id.getRealUser() != null && !id.getRealUser().toString().isEmpty()) {
      realUser = id.getRealUser().toString();
    } else {
      // if there is no real user -> this is a non proxy user
      // the user itself is the real owner
      realUser = id.getUser().getUserName();
    }
    return realUser;
  }

  /**
   * Add token stats to the owner to token count mapping.
   *
   * @param id
   */
  private void addTokenForOwnerStats(TokenIdent id) {
    String realOwner = getTokenRealOwner(id);
    tokenOwnerStats.put(realOwner,
        tokenOwnerStats.getOrDefault(realOwner, 0L)+1);
  }

  /**
   * Remove token stats to the owner to token count mapping.
   *
   * @param id
   */
  private void removeTokenForOwnerStats(TokenIdent id) {
    String realOwner = getTokenRealOwner(id);
    if (tokenOwnerStats.containsKey(realOwner)) {
      // unlikely to be less than 1 but in case
      if (tokenOwnerStats.get(realOwner) <= 1) {
        tokenOwnerStats.remove(realOwner);
      } else {
        tokenOwnerStats.put(realOwner, tokenOwnerStats.get(realOwner)-1);
      }
    }
  }

  /**
   * This method syncs token information from currentTokens to tokenOwnerStats.
   * It is used when the currentTokens is initialized or refreshed. This is
   * called from a single thread thus no synchronization is needed.
   */
  protected void syncTokenOwnerStats() {
    tokenOwnerStats.clear();
    for (TokenIdent id : currentTokens.keySet()) {
      addTokenForOwnerStats(id);
    }
  }
}
