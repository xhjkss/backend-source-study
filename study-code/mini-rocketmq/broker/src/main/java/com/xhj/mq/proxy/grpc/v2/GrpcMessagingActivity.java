package com.xhj.mq.proxy.grpc.v2;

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

import java.util.concurrent.CompletableFuture;

/**
 * gRPC 请求处理契约，骨架对应 {@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingActivity}。
 * <p>Application 持有本接口，{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity} 负责分派；
 * 具体请求在各业务 Activity 中处理。这个接口不是 Protobuf 生成的服务基类。
 * 本例不继承官方接口：裁剪 StartAndShutdown、ProxyContext、鉴权与遥测等扩展，并使用自己的协议。
 * <p>
 * TODO:多数核心接口保留官方的 CompletableFuture 结果契约，但 Future 不等于另起线程。
 *   官方 receiveMessage 的流式 Observer 在本例改为 unary 批次 Future；getConfig 是路由职责改写。
 *   失败重试和自动续期都复用官方的 changeInvisibleDuration 操作，不另增消费管理 RPC。
 */
public interface GrpcMessagingActivity {
    /**
     * 查询 Topic 路由并合并本例消费配置。
     * 职责参考 {@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingActivity#queryRoute(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.QueryRouteRequest)}；本例合并为 getConfig，不是官方同名接口，响应字段也不相同。
     * 本例分派：{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#getConfig}。
     */
    CompletableFuture<GetConfigResponse> getConfig(GetConfigRequest request);

    /**
     * 接收生产者请求，保存一条消息并返回回执。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingActivity#sendMessage(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.SendMessageRequest)}。
     * 本例分派：{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#sendMessage}。
     */
    CompletableFuture<SendMessageResponse> sendMessage(SendMessageRequest request);

    /**
     * 领取一批消息，建立本次领取身份。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingActivity#receiveMessage(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.ReceiveMessageRequest, io.grpc.stub.StreamObserver)}。官方使用 StreamObserver 返回流式响应，本例返回包含批次的 unary 响应 Future。
     * 本例分派：{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#receiveMessage}。
     */
    CompletableFuture<ReceiveMessageResponse> receiveMessage(ReceiveMessageRequest request);

    /**
     * 确认当前消费组对本次领取的处理结果。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingActivity#ackMessage(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.AckMessageRequest)}。
     * 本例分派：{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#ackMessage}。
     */
    CompletableFuture<AckMessageResponse> ackMessage(AckMessageRequest request);

    /**
     * 调整本次领取的不可见时长并返回替代凭据；失败重试和续期共用此操作。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingActivity#changeInvisibleDuration(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.ChangeInvisibleDurationRequest)}。
     * 本例分派：{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#changeInvisibleDuration}。
     */
    CompletableFuture<ChangeInvisibleDurationResponse> changeInvisibleDuration(
            ChangeInvisibleDurationRequest request);

    /**
     * 保存当前消费组的死信诊断。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingActivity#forwardMessageToDeadLetterQueue(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.ForwardMessageToDeadLetterQueueRequest)}。
     * 本例分派：{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#forwardMessageToDeadLetterQueue}。
     */
    CompletableFuture<ForwardMessageToDeadLetterQueueResponse> forwardMessageToDeadLetterQueue(
            ForwardMessageToDeadLetterQueueRequest request);

    /**
     * 登记或刷新消费者实例的存活期限。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingActivity#heartbeat(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.HeartbeatRequest)}。
     * 本例分派：{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#heartbeat}。
     */
    CompletableFuture<HeartbeatResponse> heartbeat(HeartbeatRequest request);

    /**
     * 移除当前消费者实例的登记。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingActivity#notifyClientTermination(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.NotifyClientTerminationRequest)}。
     * 本例分派：{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#notifyClientTermination}。
     */
    CompletableFuture<NotifyClientTerminationResponse> notifyClientTermination(
            NotifyClientTerminationRequest request);
}
