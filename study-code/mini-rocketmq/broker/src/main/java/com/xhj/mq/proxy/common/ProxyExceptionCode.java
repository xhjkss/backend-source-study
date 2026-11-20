package com.xhj.mq.proxy.common;

/**
 * 本地拒绝分类，职责对应 {@link org.apache.rocketmq.proxy.common.ProxyExceptionCode}。
 * <p>只保留本例使用的分类；INVALID_RECEIPT_HANDLE 与上游含义对应，TOPIC_NOT_FOUND 是固定路由适配。
 * 不宣称完整复制官方枚举；协议响应 Code 的映射见 {@link com.xhj.mq.proxy.grpc.v2.common.GrpcProxyException#getCode()}。
 */
public enum ProxyExceptionCode {
    INVALID_RECEIPT_HANDLE,
    TOPIC_NOT_FOUND
}
