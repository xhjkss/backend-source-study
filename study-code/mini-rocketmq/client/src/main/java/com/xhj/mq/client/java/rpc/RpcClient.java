package com.xhj.mq.client.java.rpc;

import com.google.common.util.concurrent.ListenableFuture;
import com.xhj.mq.protocol.AckMessageRequest;
import com.xhj.mq.protocol.AckMessageResponse;
import com.xhj.mq.protocol.ChangeInvisibleDurationRequest;
import com.xhj.mq.protocol.ChangeInvisibleDurationResponse;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueRequest;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueResponse;
import com.xhj.mq.protocol.GetConfigRequest;
import com.xhj.mq.protocol.GetConfigResponse;
import com.xhj.mq.protocol.HeartbeatRequest;
import com.xhj.mq.protocol.HeartbeatResponse;
import com.xhj.mq.protocol.NotifyClientTerminationRequest;
import com.xhj.mq.protocol.NotifyClientTerminationResponse;
import com.xhj.mq.protocol.ReceiveMessageRequest;
import com.xhj.mq.protocol.ReceiveMessageResponse;
import com.xhj.mq.protocol.SendMessageRequest;
import com.xhj.mq.protocol.SendMessageResponse;

/**
 * 对应上游 RpcClient，边界只使用生成请求、响应与通信资源，不解释消息模型或业务异常。
 */
public interface RpcClient extends AutoCloseable {
    String getEndpoint();

    /**
     * 发起一次 getConfig；失败保留原始 gRPC 异常，不自动重试。
     */
    ListenableFuture<GetConfigResponse> getConfig(GetConfigRequest request);

    /**
     * 发起一次 sendMessage；失败保留原始 gRPC 异常，不自动重试。
     */
    ListenableFuture<SendMessageResponse> sendMessage(SendMessageRequest request);

    /**
     * 发起一次 receiveMessage；失败保留原始 gRPC 异常，不自动重试。
     */
    ListenableFuture<ReceiveMessageResponse> receiveMessage(ReceiveMessageRequest request);

    /**
     * 发起一次 ackMessage；失败保留原始 gRPC 异常，不自动重试。
     */
    ListenableFuture<AckMessageResponse> ackMessage(AckMessageRequest request);

    /**
     * 发起一次 changeInvisibleDuration；失败保留原始 gRPC 异常，不自动重试。
     */
    ListenableFuture<ChangeInvisibleDurationResponse> changeInvisibleDuration(
            ChangeInvisibleDurationRequest request);

    /**
     * 发起一次 forwardMessageToDeadLetterQueue；失败保留原始 gRPC 异常，不自动重试。
     */
    ListenableFuture<ForwardMessageToDeadLetterQueueResponse> forwardMessageToDeadLetterQueue(
            ForwardMessageToDeadLetterQueueRequest request);

    /**
     * 发起一次 heartbeat；失败保留原始 gRPC 异常，不自动重试。
     */
    ListenableFuture<HeartbeatResponse> heartbeat(HeartbeatRequest request);

    /**
     * 发起一次 notifyClientTermination；失败保留原始 gRPC 异常，不自动重试。
     */
    ListenableFuture<NotifyClientTerminationResponse> notifyClientTermination(
            NotifyClientTerminationRequest request);

    @Override
    void close();
}
