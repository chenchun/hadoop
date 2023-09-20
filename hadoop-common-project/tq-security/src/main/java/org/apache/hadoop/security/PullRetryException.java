package org.apache.hadoop.security;


public class PullRetryException extends RuntimeException {
    private static final long serialVersionUID = 1915561725516487301L;

    public PullRetryException(Exception e) {
        super(e);
    }

    public PullRetryException(String msg) {
        super(msg);
    }

}
