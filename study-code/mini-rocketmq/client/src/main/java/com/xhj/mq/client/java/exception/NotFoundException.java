package com.xhj.mq.client.java.exception;

import com.xhj.mq.client.apis.ClientException;

/**
 * 目标资源不存在；只有查询路由时才解释为本节点不承载 Topic。类族对应官方 SDK 同名异常，仅保留当前使用的构造参数。
 */
public class NotFoundException extends ClientException {
    public NotFoundException(int responseCode, String message, Throwable throwable) {
        super(responseCode, message, throwable);
    }

    public NotFoundException(Throwable throwable) {
        super(throwable);
    }

    public NotFoundException(String message, Throwable throwable) {
        super(message, throwable);
    }
}
