package com.xhj.mq.client.java.exception;

import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.protocol.Code;

/**
 * 请求参数或领取凭据被拒绝。类族对应官方 SDK 同名异常，仅保留当前使用的构造参数。
 */
public class BadRequestException extends ClientException {
    public BadRequestException(int responseCode, String message, Throwable throwable) {
        super(responseCode, message, throwable);
    }

    public BadRequestException() {
        super(Code.INVALID_RECEIPT_HANDLE_VALUE, "投递凭据已过期、被替换或未登记", null);
    }

    public BadRequestException(Throwable throwable) {
        super(throwable);
    }

    public BadRequestException(String message, Throwable throwable) {
        super(message, throwable);
    }
}
