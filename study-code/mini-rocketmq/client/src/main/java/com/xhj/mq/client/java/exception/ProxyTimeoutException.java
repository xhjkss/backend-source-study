package com.xhj.mq.client.java.exception;

import com.xhj.mq.client.apis.ClientException;

/**
 * 远端不可达或未在期限内取得结果；不证明远端未执行。类族对应官方 SDK 同名异常，仅保留当前使用的构造参数。
 */
public class ProxyTimeoutException extends ClientException {
    public ProxyTimeoutException(int responseCode, String message, Throwable throwable) {
        super(responseCode, message, throwable);
    }

    public ProxyTimeoutException(Throwable throwable) {
        super(throwable);
    }

    public ProxyTimeoutException(String message, Throwable throwable) {
        super(message, throwable);
    }
}
