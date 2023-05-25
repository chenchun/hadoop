package org.apache.hadoop.security;

import com.github.benmanes.caffeine.cache.CacheLoader;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.google.common.base.Preconditions;
import com.tencent.tdw.security.authentication.tool.TokenUtil;
import com.tencent.tdw.security.beans.Token;
import com.tencent.tdw.security.beans.TokenIdent;
import com.tencent.tdw.security.beans.TokenInformation;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.security.TokenOperation.OperationType;
import org.checkerframework.checker.nullness.qual.Nullable;

public abstract class AbstractAuthTokenDelegationManager<TOKEN_ID, TOKEN_INFO> {

  private static final Log LOG = LogFactory
          .getLog(AbstractAuthTokenDelegationManager.class);

  private static final int MAX_RETRY_TIME = 5;

  private final AtomicLong pullTokenOps = new AtomicLong(0);
  private final AtomicLong updateTokenOps = new AtomicLong(0);
  private final AtomicLong cancelTokenOps = new AtomicLong(0);

  private final AtomicLong unSuccessOps = new AtomicLong(0);

  private volatile boolean running = false;
  private Thread tokenAsyncThread;
  private final BlockingQueue<TokenOperation> tokenQueue;
  private final AtomicLong currentGettingRequests = new AtomicLong(0);
  private final LoadingCache<Long, GlobalToken> globalTokens;
  private final Snowflake snowflake;
  private static final String FAKE = "THIS_IS_FAKE";
  private static final TokenInformation FAKE_TOKEN_INFO = new TokenInformation(-1, "", "", FAKE);

  public AbstractAuthTokenDelegationManager(long maxIdleTime, int maxTokenCacheNum,
                                            String serviceId) {
    this.tokenQueue = new LinkedBlockingQueue<>(AuthConfigureHolder.getUnionTokenAsyncCapacity());
    int workerId = convertToWorkerId(serviceId);
    this.snowflake = new Snowflake(workerId);
    this.globalTokens = Caffeine.newBuilder()
        .expireAfterAccess(maxIdleTime, TimeUnit.MILLISECONDS)
        .maximumSize(maxTokenCacheNum)
        .removalListener((Long k, GlobalToken v, RemovalCause c) -> {
              if (LOG.isDebugEnabled()) {
                LOG.debug("Removing " + k + " with " + v + " because of " + c);
              }
            })
        .build(new CacheLoader<Long, GlobalToken>() {
          @Override
          public @Nullable GlobalToken load(Long keyLong) {
            try {
              // since this is a heavy rpc, we should limit the
              // max thread of getting token from global
              if (currentGettingRequests.incrementAndGet() >
                      AuthConfigureHolder.getUnionTokenMaxGettingRequest()) {
                LOG.warn("Concurrent requesting to token exceed max for " + keyLong);
                return null;
              }
              Token remoteToken = pullToken(keyLong);
              if (remoteToken != null) {
                return new GlobalToken(remoteToken.getTokenId(), remoteToken.getTokenInfo());
              }
            } finally {
              currentGettingRequests.decrementAndGet();
            }
            return null;
          }
        });
  }

  private int convertToWorkerId(String serviceId) {
    try {
      int workerId = TokenUtil.getWorkerId(serviceId);
      LOG.info("Got worker id " + workerId + " for " + serviceId);
      return workerId;
    } catch (Exception ex) {
      LOG.error("Cannot get workerId from remote service, fallback using worker id "
              + "from local config, id is " + AuthConfigureHolder.getUnionTokenWorkerId(), ex);
      return AuthConfigureHolder.getUnionTokenWorkerId();
    }
  }

  public void clearGlobalToken() {
    if (globalTokens != null) {
      globalTokens.invalidateAll();
    }
  }

  public long getGlobalTokenNum() {
    return globalTokens.estimatedSize();
  }

  public long getPullTokenOps() {
    return pullTokenOps.get();
  }

  public long getUpdateTokenOps() {
    return updateTokenOps.get();
  }

  public long getCancelTokenOps() {
    return cancelTokenOps.get();
  }

  public long getUnSuccessTokenOps() {
    return unSuccessOps.get();
  }

  public int getPendingTokenNum() {
   return tokenQueue.size();
  }

  public abstract Converter<TOKEN_ID, TOKEN_INFO> getConverter();

  public long getNextId() {
    return snowflake.nextId();
  }

  public boolean pushToken(long globalId, TokenIdent tokenIdent, TokenInformation tokenInfo) {
    if (!AuthConfigureHolder.isUnionTokenEnable()) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("AuthConfigureHolder is disable, won't push");
      }
      return false;
    }

    Preconditions.checkNotNull(tokenIdent);
    Preconditions.checkNotNull(tokenInfo);
    try {
      boolean isSuccess = tokenQueue.offer(
              new TokenOperation(OperationType.PUSH, globalId, tokenInfo, tokenIdent),
              AuthConfigureHolder.getUnionTokenAsyncInterval(), TimeUnit.MILLISECONDS);
      if (!isSuccess) {
        unSuccessOps.incrementAndGet();
        LOG.debug("Push union token for " + tokenIdent + " not success");
        return false;
      }
      if (LOG.isDebugEnabled()) {
        LOG.debug("Pushed union token:" + globalId + "-" + tokenIdent);
      }
      return true;
    } catch (Exception e) {
      LOG.error("push token failed", e);
    }
    return false;
  }

  public void updateToken(long globalId, TokenInformation tokenInfo) {
    if (!AuthConfigureHolder.isUnionTokenEnable()) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("AuthConfigureHolder is disable, won't update");
      }
      return;
    }

    Preconditions.checkArgument(globalId > -1);
    Preconditions.checkNotNull(tokenInfo);

    try {
      boolean isSuccess = tokenQueue.offer(
              new TokenOperation(OperationType.UPDATE, globalId, tokenInfo),
              AuthConfigureHolder.getUnionTokenAsyncInterval(), TimeUnit.MILLISECONDS);
      if (!isSuccess) {
        unSuccessOps.incrementAndGet();
        LOG.debug("Update union token for " + globalId + " not success");
      }
      updateTokenOps.incrementAndGet();
    } catch (Exception e) {
      LOG.error("push token failed", e);
    }
    if (LOG.isDebugEnabled()) {
      LOG.debug("Update token:" + globalId + "-" + tokenInfo);
    }
  }


  public Token pullToken(long globalId) {
    Preconditions.checkArgument(globalId > -1);

    Token token = null;
    int count = 0;
    while (token == null && count < MAX_RETRY_TIME) {
      try {
        token = TokenUtil.pull(globalId);
        if (token != null) {
          LOG.info("Pulled token:" + globalId + "-" + token);
          return token;
        }
        pullTokenOps.incrementAndGet();
      } catch (Exception e) {
        LOG.error("Pull globalToken failed", e);
      }
      try {
        LOG.warn("Cannot get token from remote, retry getting again for " + globalId);
        TimeUnit.MILLISECONDS.sleep(AuthConfigureHolder.getUnionTokenAsyncInterval());
      } catch (Exception ignored) {}
      count += 1;
    }
    return null;
  }

  public void cancelToken(long globalId) {
    if (!AuthConfigureHolder.isUnionTokenEnable()) {
      if (LOG.isDebugEnabled()) {
        LOG.debug("AuthConfigureHolder is disable, won't cancel");
      }
      return;
    }

    Preconditions.checkArgument(globalId > -1);

    try {
      boolean isSuccess = tokenQueue.offer(
              new TokenOperation(OperationType.CANCEL, globalId),
              AuthConfigureHolder.getUnionTokenAsyncInterval(), TimeUnit.MILLISECONDS);
      if (!isSuccess) {
        unSuccessOps.incrementAndGet();
        LOG.debug("Cancel union token for " + globalId + " not success");
      }
      cancelTokenOps.incrementAndGet();
      // cancel global cache any way.
      globalTokens.invalidate(globalId);
    } catch (Exception e) {
      LOG.error("cancel token failed", e);
    }
    if (LOG.isDebugEnabled()) {
      LOG.debug("Canceled token:" + globalId);
    }
  }

  public TokenInformation getToken(long tokenId, TokenIdent identifier) {
    return getToken(tokenId, identifier, false);
  }

  public TokenInformation getToken(long tokenId, TokenIdent identifier, boolean isRetry) {
    GlobalToken token = null;
    token = globalTokens.get(tokenId);
    long now = System.currentTimeMillis();
    if (token == null || token.getTokenInfo() == null ||
        token.getTokenInfo().getRenewDate() < now) {
      if (!isRetry) {
        LOG.warn(String.format("Cannot find %s with %s in cache or remote or expired, try again",
            tokenId, identifier));
        globalTokens.invalidate(tokenId);
        return getToken(tokenId, identifier, true);
      }
      return null;
    }
    return token.getTokenInfo();
  }

  /**
   * should be called before this object is used
   */
  public void startThreads() {
    Preconditions.checkState(!running);
    synchronized (this) {
      running = true;
      final TokenAsync tokenAsync = new TokenAsync();
      tokenAsyncThread = new Thread(tokenAsync);
      tokenAsyncThread.setDaemon(true);
      tokenAsyncThread.setName(tokenAsync.toString());
      tokenAsyncThread.start();
    }
  }


  /**
   * should be called before this object is used
   */
  public void stopThreads() {
    synchronized (this) {
      running = false;
      if (tokenAsyncThread != null) {
        tokenAsyncThread.interrupt();
        try {
          tokenAsyncThread.join();
        } catch (InterruptedException e) {
          throw new RuntimeException(
                  "Unable to join on token removal thread", e);
        }
      }
    }
  }

  private class TokenAsync extends TokenAsyncService {

    @Override
    public void run() {
      try {
        while (running) {
          handleQueueToken(true);
          // remove cache if global cache is full.
          TimeUnit.MILLISECONDS.sleep(AuthConfigureHolder.getUnionTokenAsyncInterval());
        }
      } catch (Throwable t) {
        LOG.warn("TokenAsync thread received unexpected exception", t);
      }
      if (tokenQueue.size() > 0) {
        LOG.warn("Token queue is not fully flush with " + tokenQueue.size());
        handleQueueToken(false);
      }
      this.close();
    }

    public TokenAsync() {
      super(tokenQueue);
    }

  }


  public interface Converter<TOKEN_ID, TOKEN_INFO> {
    TokenIdent toId(TOKEN_ID tId);

    TOKEN_INFO toInfo(TokenInformation tInfo);

    TokenInformation toInfo(TOKEN_INFO tInfo);
  }


  static class GlobalToken extends Token {

    private long syncTime;

    GlobalToken(TokenIdent tokenId,
                TokenInformation tokenInfo) {
      super(tokenId, tokenInfo);
      this.syncTime = System.currentTimeMillis();
    }

    void updateTokenInfo(TokenInformation tokenInfo) {
      setTokenInfo(tokenInfo);
      syncTime = System.currentTimeMillis();
    }

    long getSyncTime() {
      return syncTime;
    }

    @Override
    public long getId() {
      return super.getId();
    }

    @Override
    public TokenIdent getTokenId() {
      return super.getTokenId();
    }

    @Override
    public TokenInformation getTokenInfo() {
      return super.getTokenInfo();
    }
  }

}
