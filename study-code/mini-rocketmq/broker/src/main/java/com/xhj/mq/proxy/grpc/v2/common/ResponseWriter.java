package com.xhj.mq.proxy.grpc.v2.common;

import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

/**
 * 响应写回工具，骨架对应 {@link org.apache.rocketmq.proxy.grpc.v2.common.ResponseWriter}。
 * <p>保留 {@link #write} → {@link #writeResponse} → {@link #isCancelled} 的职责分工。
 * 本例用类初始化提供单例，不复制官方的双重检查创建；写响应逻辑仍按同名方法对照。
 */
public final class ResponseWriter {
    private static final ResponseWriter INSTANCE = new ResponseWriter();

    private ResponseWriter() {
    }

    /**
     * 取得本例共享写回工具；单例创建方式经过简化。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.common.ResponseWriter#getInstance}。
     */
    public static ResponseWriter getInstance() {
        return INSTANCE;
    }

    /**
     * 写入一个响应，成功写入后调用 onCompleted 结束 unary RPC。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.common.ResponseWriter#write}。
     */
    public <T> void write(StreamObserver<T> observer, T response) {
        if (writeResponse(observer, response)) {
            observer.onCompleted();
        }
    }

    /**
     * 仅写入响应内容；空结果或已取消请求返回 false，不将取消当成发送成功。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.common.ResponseWriter#writeResponse}。
     */
    public <T> boolean writeResponse(StreamObserver<T> observer, T response) {
        if (response == null || isCancelled(observer)) {
            return false;
        }
        try {
            observer.onNext(response);
        } catch (io.grpc.StatusRuntimeException statusRuntimeException) {
            if (statusRuntimeException.getStatus().getCode() == io.grpc.Status.Code.CANCELLED) {
                return false;
            }
            throw statusRuntimeException;
        }
        return true;
    }

    /**
     * 检查本次服务调用是否已被客户端取消，不查询 MQ 消费状态。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.common.ResponseWriter#isCancelled}。
     */
    public <T> boolean isCancelled(StreamObserver<T> observer) {
        return observer instanceof ServerCallStreamObserver<?> serverObserver
                && serverObserver.isCancelled();
    }
}
