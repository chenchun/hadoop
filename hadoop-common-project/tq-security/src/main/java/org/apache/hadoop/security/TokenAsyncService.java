package org.apache.hadoop.security;

import static org.apache.hadoop.security.TokenOperation.OperationType.CANCEL;
import static org.apache.hadoop.security.TokenOperation.OperationType.PUSH;
import static org.apache.hadoop.security.TokenOperation.OperationType.UPDATE;

import com.tencent.tdw.security.authentication.tool.TokenUtil;
import com.tencent.tdw.security.beans.Token;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.hadoop.security.TokenOperation.OperationType;

public abstract class TokenAsyncService implements Runnable {

    private static final int CORE_SIZE = 1;
    private static final int MAX_RETRY_SUBMIT = 3;
    private static final int MAX_CORE_SIZE = 20;
    private static final int MAX_CAPACITY_SIZE = MAX_CORE_SIZE * 2;
    private static final int MAX_CANCEL_SIZE = MAX_CORE_SIZE / 2;
    private static final int KEEP_ALIVE_TIME = 60;

    private static final Log LOG = LogFactory
            .getLog(AbstractAuthTokenDelegationManager.class);
    private final ThreadPoolExecutor threadPoolExecutor;

    private final AtomicInteger cancelThreads = new AtomicInteger(0);

    private final BlockingQueue<TokenOperation> tokenQueue;

    private final BlockingQueue<Runnable> workQueue =
            new LinkedBlockingQueue<>(MAX_CAPACITY_SIZE);

    public TokenAsyncService(BlockingQueue<TokenOperation> tokenQueue) {

        final ThreadGroup threadGroup = Thread.currentThread().getThreadGroup();

        final ThreadFactory namedFactory = new ThreadFactory() {
            private final AtomicLong threadNumber = new AtomicLong(1);
            private final ThreadGroup group = threadGroup;

            @Override
            public Thread newThread(Runnable r) {
                final String name = "token-async-pool" + threadNumber.getAndIncrement();
                return new Thread(group, r, name);
            }
        };

            // init with a thread pool.
        this.threadPoolExecutor = new ThreadPoolExecutor(
                CORE_SIZE, MAX_CORE_SIZE, KEEP_ALIVE_TIME, TimeUnit.SECONDS,
                workQueue, r -> {
                    Thread t = namedFactory.newThread(r);
                    if (!t.isDaemon()) {
                        t.setDaemon(true);
                    }
                    if (t.getPriority() != Thread.NORM_PRIORITY) {
                        t.setPriority(Thread.NORM_PRIORITY);
                    }
                    return t;
                });
        this.tokenQueue = tokenQueue;

    }

    /**
     * if not async, run it directly.
     * @param isAsync
     * @param runnable
     * @throws InterruptedException
     */
    private void runWithSubmit(boolean isAsync,  Runnable runnable) throws InterruptedException {
        int retryTime = 0;
        if (isAsync) {
            while (retryTime < MAX_RETRY_SUBMIT) {
                try {
                    threadPoolExecutor.submit(runnable);
                    retryTime = MAX_RETRY_SUBMIT;
                } catch (RejectedExecutionException ex) {
                    retryTime += 1;
                    LOG.warn("Tasks rejected, retry again with retry time " + retryTime);
                    TimeUnit.SECONDS.sleep(1);
                }
            }
        } else {
            runnable.run();
        }
    }

    public void addBackToQueue(List<Token> retryList, OperationType type) {
        for (Token token : retryList) {
            if (token instanceof TokenWithRetry) {
                TokenWithRetry tokenWithRetry = (TokenWithRetry) token;
                tokenWithRetry.setRetryTime(tokenWithRetry.getRetryTime() + 1);
                boolean retried = false;
                if (tokenWithRetry.getRetryTime() < MAX_RETRY_SUBMIT) {
                    retried = tokenQueue.offer(new TokenOperation(type, tokenWithRetry));
                }
                if (!retried) {
                    LOG.warn("Cannot retry " + token);
                }
            } else {
                // first time token added to retry.
                TokenWithRetry tokenWithRetry = new TokenWithRetry(
                        token.getId(), token.getTokenId(), token.getTokenInfo());
                tokenWithRetry.setRetryTime(1);
                if (!tokenQueue.offer(new TokenOperation(type,tokenWithRetry))){
                    LOG.warn("Cannot retry " + token);
                }
            }
        }
    }


    /**
     * handle token with thread pool
     * @param isAsync
     * @param pushList
     * @param updateList
     * @param cancelList
     * @throws InterruptedException
     */
    public void handleSortedToken(boolean isAsync, final List<Token> pushList,
            final List<Token> updateList, final List<Long> cancelList) throws InterruptedException {

        // submit push batch.
        runWithSubmit(isAsync, () -> {
            try {
                if (!pushList.isEmpty()) {
                    TokenUtil.push(pushList);
                }
            } catch (Exception e) {
                LOG.warn("Got exception with", e);
                addBackToQueue(pushList, PUSH);
            }
        });

        // submit update batch
        runWithSubmit(isAsync, () -> {
            if (!updateList.isEmpty()) {
                try {
                    TokenUtil.updateInfo(updateList);
                } catch (Exception e) {
                    LOG.warn("Got exception with", e);
                    addBackToQueue(updateList, UPDATE);
                }
            }
        });
        // make sure cancel threads not full
        if (cancelThreads.get() < MAX_CANCEL_SIZE) {
            runWithSubmit(isAsync, () -> {
                if (!cancelList.isEmpty()) {
                    cancelThreads.incrementAndGet();
                    try {
                        TokenUtil.cancel(cancelList);
                    } catch (Exception e) {
                        LOG.warn("Cannot cancel with token num , no need to retry as it will be expired"
                                + cancelList.size());
                    } finally {
                        cancelThreads.decrementAndGet();
                    }
                }
            });
        } else {
            LOG.warn("there are more than 10 thread running cancel, cannot submit any more");
        }
    }

    /**
     * handle token in queue.
     */
    public void handleQueueToken(boolean isAsync) {
        try {
            while (!tokenQueue.isEmpty()) {
                List<TokenOperation> tmpList = new ArrayList<>();
                List<Token> pushList = new ArrayList<>();
                List<Token> updateList = new ArrayList<>();
                List<Long> cancelList = new ArrayList<>();
                if (isAsync) {
                    // if is async, drain queue with size limitation.
                    tokenQueue.drainTo(tmpList, AuthConfigureHolder.getUnionTokenAsyncBatch());
                } else {
                    // if not, handle all tokens asap.
                    tokenQueue.drainTo(tmpList);
                }
                for (TokenOperation operation : tmpList) {
                    switch (operation.getType()) {
                        case PUSH:
                            pushList.add(operation.getToken());
                            break;
                        case UPDATE:
                            updateList.add(operation.getToken());
                            break;
                        case CANCEL:
                            cancelList.add(operation.getToken().getId());
                            break;
                        default:
                            break;
                    }
                }
                handleSortedToken(isAsync, pushList, updateList, cancelList);
            }
        } catch (Exception ex) {
            LOG.error("Exception in token async", ex);
        }
    }

    public void close() {
        this.threadPoolExecutor.shutdown();
    }

}
