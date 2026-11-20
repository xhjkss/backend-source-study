package com.xhj.mq.client.java.impl;

import com.google.common.util.concurrent.ListenableFuture;
import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.java.exception.BadRequestException;
import com.xhj.mq.client.java.exception.InternalErrorException;
import com.xhj.mq.client.java.exception.NotFoundException;
import com.xhj.mq.client.java.exception.ProxyTimeoutException;
import com.xhj.mq.protocol.Status;

import io.grpc.StatusRuntimeException;

import java.util.Objects;
import java.util.concurrent.ExecutionException;

/**
 * ClientImpl
 *
 * @author XJks
 * @description 对应上游客户端公共基类，持有 ClientManager，提供共享通信资源、Future 等待及响应状态解释边界。
 * <p>不复制自动服务生命周期、遥测和鉴权；启动关闭继续由 Producer/PushConsumer 的实际拥有者控制。
 * 本例公开 API 使用受检 ClientException；共享静态等待入口保留原始传输原因，
 * 业务结果另由响应体 Status 解释。状态名称取当前使用的官方子集，编号不构成线上兼容协议。
 */
public abstract class ClientImpl {
    /**
     * 由应用提供并可被多个生产者/消费者共享的通信管理器；派生客户端不因持有它就接管关闭责任。
     */
    protected final ClientManager clientManager;

    /**
     * 保存共享管理器引用并校验非空，不创建连接或启动后台任务。
     */
    protected ClientImpl(ClientManager clientManager) {
        this.clientManager = Objects.requireNonNull(clientManager, "clientManager");
    }

    /**
     * 供所属消费者的 ProcessQueue 等内部组件取得同一个通信管理器，不复制资源或重建 Channel。
     */
    public ClientManager getClientManager() {
        return clientManager;
    }

    /**
     * 对照 {@link org.apache.rocketmq.client.java.impl.ClientImpl#handleClientFuture(com.google.common.util.concurrent.ListenableFuture)} 的等待和异常展开边界。
     * ProducerImpl 和 ClientManagerImpl 共用本等待边界；这里展开原始传输原因，业务 Status 另由 checkResponseStatus 解释。
     */
    public static <T> T handleClientFuture(ListenableFuture<T> responseFuture)
            throws ClientException {
        try {
            return responseFuture.get();
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            throw new ClientException(interruptedException);
        } catch (ExecutionException executionException) {
            Throwable throwable = executionException.getCause();
            if (throwable instanceof StatusRuntimeException statusRuntimeException) {
                // TODO:没有正常响应体时，不伪造 TOPIC_NOT_FOUND 或凭据失效等业务事实。
                // 超时/不可达仍单列，供现有结果请求的重试边界识别；responseCode 保持 -1。
                throw switch (statusRuntimeException.getStatus().getCode()) {
                    case UNAVAILABLE, DEADLINE_EXCEEDED ->
                            new ProxyTimeoutException(statusRuntimeException);
                    default -> new ClientException(statusRuntimeException);
                };
            }
            if (throwable instanceof ClientException clientException) {
                throw clientException;
            }
            if (throwable instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new ClientException(throwable == null ? executionException : throwable);
        }
    }

    /**
     * 对应 SDK 各操作的 Status 解释；必须先查状态，再读取成功响应的业务字段。
     */
    public static void checkResponseStatus(Status status) throws ClientException {
        int responseCode = status.getCodeValue();
        String message = status.getMessage();
        switch (status.getCode()) {
            case OK -> {
                return;
            }
            case BAD_REQUEST, INVALID_RECEIPT_HANDLE ->
                    throw new BadRequestException(responseCode, message, null);
            case TOPIC_NOT_FOUND -> throw new NotFoundException(responseCode, message, null);
            case PROXY_TIMEOUT -> throw new ProxyTimeoutException(responseCode, message, null);
            case INTERNAL_SERVER_ERROR, CODE_UNSPECIFIED, UNRECOGNIZED ->
                    throw new InternalErrorException(responseCode, message, null);
        }
    }
}
