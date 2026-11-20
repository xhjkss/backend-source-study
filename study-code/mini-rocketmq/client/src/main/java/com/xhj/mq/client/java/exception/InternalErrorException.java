package com.xhj.mq.client.java.exception;

import com.xhj.mq.client.apis.ClientException;

/**
 * 远程处理出现未分类的内部失败。类族对应官方 SDK 同名异常，仅保留当前使用的构造参数。
 */
public class InternalErrorException extends ClientException {
    public InternalErrorException(int responseCode, String message, Throwable throwable) {
        super(responseCode, message, throwable);
    }

    public InternalErrorException(Throwable throwable) {
        super(throwable);
    }

    public InternalErrorException(String message, Throwable throwable) {
        super(message, throwable);
    }
}
