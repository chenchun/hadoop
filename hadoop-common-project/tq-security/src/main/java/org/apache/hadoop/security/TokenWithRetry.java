package org.apache.hadoop.security;

import com.tencent.tdw.security.beans.Token;
import com.tencent.tdw.security.beans.TokenIdent;
import com.tencent.tdw.security.beans.TokenInformation;

public class TokenWithRetry extends Token {

    private int retryTime;

    public TokenWithRetry(long id, TokenIdent tokenId, TokenInformation tokenInfo) {
        super(id, tokenId, tokenInfo);
    }

    public int getRetryTime() {
        return retryTime;
    }

    public void setRetryTime(int retryTime) {
        this.retryTime = retryTime;
    }
}
