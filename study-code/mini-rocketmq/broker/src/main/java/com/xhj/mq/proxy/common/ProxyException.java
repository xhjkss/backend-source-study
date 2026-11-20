package com.xhj.mq.proxy.common;

/**
 * 服务端处理异常，骨架对应 {@link org.apache.rocketmq.proxy.common.ProxyException}。
 * <p>通过 {@link com.xhj.mq.proxy.common.ProxyExceptionCode} 区分本地拒绝；在响应边界由 {@link com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder#buildStatus(Throwable)} 翻译。
 * 不直接传给 SDK，也不是两端共享的异常基类。
 */
public class ProxyException extends RuntimeException {
    private final ProxyExceptionCode code;

    public ProxyException(ProxyExceptionCode code, String message) {
        super(message);
        this.code = code;
    }

    public ProxyException(ProxyExceptionCode code, String message, Throwable throwable) {
        super(message, throwable);
        this.code = code;
    }

    /**
     * 读取本地拒绝分类，对照 {@link org.apache.rocketmq.proxy.common.ProxyException#getCode()}；尚未转换成网络响应 Status。
     */
    public ProxyExceptionCode getCode() {
        return code;
    }
}
