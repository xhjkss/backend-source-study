package com.xhj.mq.proxy.grpc.v2.common;

import com.xhj.mq.protocol.Code;
import com.xhj.mq.proxy.common.ProxyException;

/**
 * 协议业务错误，对照 {@link org.apache.rocketmq.proxy.grpc.v2.common.GrpcProxyException} 的错误分类转换职责。
 * <p>保留 ProxyException 到协议 Code 的映射，使用本例的精简 Code，不与 gRPC transport 状态混用。
 * Throwable 留在服务端诊断，网络只传状态与描述；{@link #getCode()} 对应官方同名访问入口。
 */
public class GrpcProxyException extends RuntimeException {
    private final Code code;

    public GrpcProxyException(Code code, String message, Throwable throwable) {
        super(message, throwable);
        this.code = code;
    }

    public GrpcProxyException(ProxyException proxyException) {
        this(
                switch (proxyException.getCode()) {
                    case INVALID_RECEIPT_HANDLE -> Code.INVALID_RECEIPT_HANDLE;
                    case TOPIC_NOT_FOUND -> Code.TOPIC_NOT_FOUND;
                },
                proxyException.getMessage(),
                proxyException);
    }

    /**
     * 读取已映射的协议业务分类，对照 {@link org.apache.rocketmq.proxy.grpc.v2.common.GrpcProxyException#getCode()}。
     */
    public Code getCode() {
        return code;
    }
}
