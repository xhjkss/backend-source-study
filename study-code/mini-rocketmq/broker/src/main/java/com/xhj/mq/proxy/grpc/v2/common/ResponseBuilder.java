package com.xhj.mq.proxy.grpc.v2.common;

import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.Status;
import com.xhj.mq.proxy.common.ProxyException;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * ResponseBuilder
 *
 * @author XJks
 * @description 对照 {@link org.apache.rocketmq.proxy.grpc.v2.common.ResponseBuilder}，将本地处理异常转换成业务响应 Status。
 * <p>不重复执行业务，不把服务端 Java 异常对象序列化给 SDK；原生传输失败与业务状态是不同边界。
 */
public final class ResponseBuilder {
    private static final ResponseBuilder INSTANCE = new ResponseBuilder();

    private ResponseBuilder() {
    }

    /**
     * 取得共享状态构造器，对照 {@link org.apache.rocketmq.proxy.grpc.v2.common.ResponseBuilder#getInstance()}。
     */
    public static ResponseBuilder getInstance() {
        return INSTANCE;
    }

    /**
     * 解开 Future 的外层异常后再解释原始失败，不将 CompletionException 当成业务分类。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.common.ResponseBuilder#buildStatus(Throwable)}。
     */
    public Status buildStatus(Throwable throwable) {
        while ((throwable instanceof CompletionException || throwable instanceof ExecutionException)
                && throwable.getCause() != null) {
            throwable = throwable.getCause();
        }
        if (throwable instanceof ProxyException proxyException) {
            throwable = new GrpcProxyException(proxyException);
        }
        if (throwable instanceof GrpcProxyException grpcProxyException) {
            return buildStatus(grpcProxyException.getCode(), grpcProxyException.getMessage());
        }
        if (throwable instanceof IllegalArgumentException) {
            return buildStatus(Code.BAD_REQUEST, throwable.getMessage());
        }
        if (throwable instanceof io.grpc.StatusRuntimeException statusRuntimeException) {
            Code code =
                    switch (statusRuntimeException.getStatus().getCode()) {
                        case UNAVAILABLE, DEADLINE_EXCEEDED -> Code.PROXY_TIMEOUT;
                        case INVALID_ARGUMENT -> Code.BAD_REQUEST;
                        case NOT_FOUND -> Code.TOPIC_NOT_FOUND;
                        case FAILED_PRECONDITION -> Code.INVALID_RECEIPT_HANDLE;
                        default -> Code.INTERNAL_SERVER_ERROR;
                    };
            return buildStatus(code, statusRuntimeException.getStatus().getDescription());
        }
        return buildStatus(Code.INTERNAL_SERVER_ERROR, throwable.getMessage());
    }

    /**
     * 成功与错误都使用同一种协议状态，不添加当前未使用的 requestId/namespace 等字段。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.common.ResponseBuilder#buildStatus(apache.rocketmq.v2.Code, String)}；Code 数字使用本例连续编号。
     */
    public Status buildStatus(Code code, String message) {
        return Status.newBuilder()
                .setCode(code)
                .setMessage(message == null ? code.name() : message)
                .build();
    }
}
