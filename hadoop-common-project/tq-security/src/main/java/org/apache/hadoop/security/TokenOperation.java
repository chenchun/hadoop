package org.apache.hadoop.security;

import com.tencent.tdw.security.beans.Token;
import com.tencent.tdw.security.beans.TokenIdent;
import com.tencent.tdw.security.beans.TokenInformation;

public class TokenOperation {
    public static enum OperationType {
        PUSH,
        UPDATE,
        CANCEL
    }

    private final Token token;

    public OperationType getType() {
        return type;
    }


    private final OperationType type;

    public TokenOperation(OperationType type, Token token) {
        this.type = type;
        this.token = token;
    }

    public TokenOperation(OperationType type, long globalId) {
        this.type = type;
        this.token = new Token();
        this.token.setId(globalId);
    }

    public TokenOperation(OperationType type, long globalId, TokenInformation tokenInfo) {
        this.type = type;
        this.token = new Token();
        this.token.setId(globalId);
        this.token.setTokenInfo(tokenInfo);
    }

    public TokenOperation(OperationType type, long globalId, TokenInformation tokenInfo, TokenIdent tokenIdent) {
        this.token = new Token(globalId, tokenIdent, tokenInfo);
        this.type = type;
    }

    public Token getToken() {
        return token;
    }
}
