package com.xhj.mq.proxy.grpc.v2;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.protocol.AckMessageRequest;
import com.xhj.mq.protocol.AckMessageResponse;
import com.xhj.mq.protocol.ChangeInvisibleDurationRequest;
import com.xhj.mq.protocol.ChangeInvisibleDurationResponse;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueRequest;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueResponse;
import com.xhj.mq.protocol.GetConfigRequest;
import com.xhj.mq.protocol.GetConfigResponse;
import com.xhj.mq.protocol.HeartbeatRequest;
import com.xhj.mq.protocol.HeartbeatResponse;
import com.xhj.mq.protocol.MessagingServiceGrpc;
import com.xhj.mq.protocol.NotifyClientTerminationRequest;
import com.xhj.mq.protocol.NotifyClientTerminationResponse;
import com.xhj.mq.protocol.ReceiveMessageRequest;
import com.xhj.mq.protocol.ReceiveMessageResponse;
import com.xhj.mq.protocol.SendMessageRequest;
import com.xhj.mq.protocol.SendMessageResponse;
import com.xhj.mq.protocol.Status;
import com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder;
import com.xhj.mq.proxy.grpc.v2.common.ResponseWriter;

import io.grpc.stub.StreamObserver;

import lombok.extern.slf4j.Slf4j;

import java.util.function.Function;

/**
 * GrpcMessagingApplication
 *
 * @author XJks
 * @description gRPC 服务入口，骨架对应 {@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication}。
 * <p>与官方一样持有 {@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingActivity}，将生成请求交给它，再由 {@link #writeResponse} 写回结果。
 * 本例保留 {@link com.xhj.mq.proxy.grpc.GrpcServer} 的独立请求执行器，裁剪 RequestPipeline、鉴权和各业务独立线程池。
 * <p>{@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity} 组装具体 Activity；入口不直接操作 Broker 消费状态。
 * 方法旁区分同名核心操作、receiveMessage 的响应形态简化和本例扩展，不能仅凭类名相同推断协议兼容。
 */
@Slf4j
public final class GrpcMessagingApplication extends MessagingServiceGrpc.MessagingServiceImplBase {
    /**
     * 请求处理契约；持有关系对照 {@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#grpcMessagingActivity}。
     * 当前对象由 {@link #create} 装配为 {@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity}。
     */
    private final GrpcMessagingActivity grpcMessagingActivity;

    private GrpcMessagingApplication(GrpcMessagingActivity grpcMessagingActivity) {
        this.grpcMessagingActivity = grpcMessagingActivity;
    }

    /**
     * 组装 Application 与默认 Activity，实现入口与业务处理集合的分离。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#create(org.apache.rocketmq.proxy.processor.MessagingProcessor)}。
     * 本例用 BrokerController 组装 {@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity}，不创建官方鉴权 Pipeline。
     */
    public static GrpcMessagingApplication create(BrokerController brokerController) {
        return new GrpcMessagingApplication(new DefaultGrpcMessagingActivity(brokerController));
    }

    /**
     * 查询 Topic 路由并合并本例消费配置。
     * 职责参考 {@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#queryRoute(apache.rocketmq.v2.QueryRouteRequest, io.grpc.stub.StreamObserver)}；本例合并为 getConfig，不是官方同名接口，响应字段也不相同。
     * 本例调用：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingActivity#getConfig}。
     */
    @Override
    public void getConfig(GetConfigRequest request, StreamObserver<GetConfigResponse> observer) {
        log.trace("RPC_REQUEST method=getConfig");
        grpcMessagingActivity
                .getConfig(request)
                .whenComplete(
                        (response, throwable) ->
                                writeResponse(
                                        "getConfig",
                                        observer,
                                        response,
                                        throwable,
                                        status ->
                                                GetConfigResponse.newBuilder()
                                                        .setStatus(status)
                                                        .build()));
    }

    /**
     * 接收生产者请求，保存一条消息并返回回执。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#sendMessage(apache.rocketmq.v2.SendMessageRequest, io.grpc.stub.StreamObserver)}。
     * 本例调用：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingActivity#sendMessage}。
     */
    @Override
    public void sendMessage(
            SendMessageRequest request, StreamObserver<SendMessageResponse> observer) {
        log.trace("RPC_REQUEST method=sendMessage");
        grpcMessagingActivity
                .sendMessage(request)
                .whenComplete(
                        (response, throwable) ->
                                writeResponse(
                                        "sendMessage",
                                        observer,
                                        response,
                                        throwable,
                                        status ->
                                                SendMessageResponse.newBuilder()
                                                        .setStatus(status)
                                                        .build()));
    }

    /**
     * 领取一批消息，建立本次领取身份。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#receiveMessage(apache.rocketmq.v2.ReceiveMessageRequest, io.grpc.stub.StreamObserver)}。官方使用 StreamObserver 返回流式响应，本例返回包含批次的 unary 响应 Future。
     * 本例调用：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingActivity#receiveMessage}。
     */
    @Override
    public void receiveMessage(
            ReceiveMessageRequest request, StreamObserver<ReceiveMessageResponse> observer) {
        log.trace("RPC_REQUEST method=receiveMessage");
        grpcMessagingActivity
                .receiveMessage(request)
                .whenComplete(
                        (response, throwable) ->
                                writeResponse(
                                        "receiveMessage",
                                        observer,
                                        response,
                                        throwable,
                                        status ->
                                                ReceiveMessageResponse.newBuilder()
                                                        .setStatus(status)
                                                        .build()));
    }

    /**
     * 确认当前消费组对本次领取的处理结果。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#ackMessage(apache.rocketmq.v2.AckMessageRequest, io.grpc.stub.StreamObserver)}。
     * 本例调用：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingActivity#ackMessage}。
     */
    @Override
    public void ackMessage(AckMessageRequest request, StreamObserver<AckMessageResponse> observer) {
        log.trace("RPC_REQUEST method=ackMessage");
        grpcMessagingActivity
                .ackMessage(request)
                .whenComplete(
                        (response, throwable) ->
                                writeResponse(
                                        "ackMessage",
                                        observer,
                                        response,
                                        throwable,
                                        status ->
                                                AckMessageResponse.newBuilder()
                                                        .setStatus(status)
                                                        .build()));
    }

    /**
     * 调整本次领取的不可见时长并返回替代凭据；失败重试和续期共用此操作。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#changeInvisibleDuration(apache.rocketmq.v2.ChangeInvisibleDurationRequest, io.grpc.stub.StreamObserver)}。
     * 本例调用：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingActivity#changeInvisibleDuration}。
     */
    @Override
    public void changeInvisibleDuration(
            ChangeInvisibleDurationRequest request,
            StreamObserver<ChangeInvisibleDurationResponse> observer) {
        log.trace("RPC_REQUEST method=changeInvisibleDuration");
        grpcMessagingActivity
                .changeInvisibleDuration(request)
                .whenComplete(
                        (response, throwable) ->
                                writeResponse(
                                        "changeInvisibleDuration",
                                        observer,
                                        response,
                                        throwable,
                                        status ->
                                                ChangeInvisibleDurationResponse.newBuilder()
                                                        .setStatus(status)
                                                        .build()));
    }

    /**
     * 保存当前消费组的死信诊断。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#forwardMessageToDeadLetterQueue(apache.rocketmq.v2.ForwardMessageToDeadLetterQueueRequest, io.grpc.stub.StreamObserver)}。
     * 本例调用：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingActivity#forwardMessageToDeadLetterQueue}。
     */
    @Override
    public void forwardMessageToDeadLetterQueue(
            ForwardMessageToDeadLetterQueueRequest request,
            StreamObserver<ForwardMessageToDeadLetterQueueResponse> observer) {
        log.trace("RPC_REQUEST method=forwardMessageToDeadLetterQueue");
        grpcMessagingActivity
                .forwardMessageToDeadLetterQueue(request)
                .whenComplete(
                        (response, throwable) ->
                                writeResponse(
                                        "forwardMessageToDeadLetterQueue",
                                        observer,
                                        response,
                                        throwable,
                                        status ->
                                                ForwardMessageToDeadLetterQueueResponse.newBuilder()
                                                        .setStatus(status)
                                                        .build()));
    }

    /**
     * 登记或刷新消费者实例的存活期限。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#heartbeat(apache.rocketmq.v2.HeartbeatRequest, io.grpc.stub.StreamObserver)}。
     * 本例调用：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingActivity#heartbeat}。
     */
    @Override
    public void heartbeat(HeartbeatRequest request, StreamObserver<HeartbeatResponse> observer) {
        log.trace("RPC_REQUEST method=heartbeat");
        grpcMessagingActivity
                .heartbeat(request)
                .whenComplete(
                        (response, throwable) ->
                                writeResponse(
                                        "heartbeat",
                                        observer,
                                        response,
                                        throwable,
                                        status ->
                                                HeartbeatResponse.newBuilder()
                                                        .setStatus(status)
                                                        .build()));
    }

    /**
     * 移除当前消费者实例的登记。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#notifyClientTermination(apache.rocketmq.v2.NotifyClientTerminationRequest, io.grpc.stub.StreamObserver)}。
     * 本例调用：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingActivity#notifyClientTermination}。
     */
    @Override
    public void notifyClientTermination(
            NotifyClientTerminationRequest request,
            StreamObserver<NotifyClientTerminationResponse> observer) {
        log.trace("RPC_REQUEST method=notifyClientTermination");
        grpcMessagingActivity
                .notifyClientTermination(request)
                .whenComplete(
                        (response, throwable) ->
                                writeResponse(
                                        "notifyClientTermination",
                                        observer,
                                        response,
                                        throwable,
                                        status ->
                                                NotifyClientTerminationResponse.newBuilder()
                                                        .setStatus(status)
                                                        .build()));
    }

    /**
     * 将已完成的 Activity 结果或错误写回本次 RPC，不再次执行业务。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.GrpcMessagingApplication#writeResponse}，保留 errorResponseCreator 及统一响应出口职责。
     * 下一步：{@link com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder#buildStatus(Throwable)} → {@link com.xhj.mq.proxy.grpc.v2.common.ResponseWriter#write}。
     * TODO:errorResponseCreator 只用业务 Status 构造当前响应类型，不执行业务，也不注册网络重试。
     *   业务拒绝仍通过 onNext/onCompleted 返回 Status；原生网络失败不伪造成业务响应。
     */
    private <T> void writeResponse(
            String method,
            StreamObserver<T> observer,
            T response,
            Throwable throwable,
            Function<Status, T> errorResponseCreator) {
        if (throwable != null) {
            Status status = ResponseBuilder.getInstance().buildStatus(throwable);
            if (status.getCode() == Code.INTERNAL_SERVER_ERROR) {
                log.error("RPC_FAILED method={} code={}", method, status.getCode(), throwable);
            } else {
                log.debug("RPC_REJECTED method={} code={}", method, status.getCode());
            }
            ResponseWriter.getInstance().write(observer, errorResponseCreator.apply(status));
            return;
        }
        ResponseWriter.getInstance().write(observer, response);
        log.trace("RPC_RESPONSE method={} code=OK", method);
    }
}
