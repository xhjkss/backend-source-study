package com.xhj.mq.proxy.grpc.v2;

import com.xhj.mq.broker.BrokerController;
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
import com.xhj.mq.proxy.grpc.v2.client.ClientActivity;
import com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity;
import com.xhj.mq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity;
import com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity;
import com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity;
import com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity;
import com.xhj.mq.proxy.grpc.v2.route.RouteActivity;

import java.util.concurrent.CompletableFuture;

/**
 * Activity 的组装与分派实现，对应 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity}。
 * <p>官方和本例都实现各自的 GrpcMessagingActivity，并持有发送、领取、确认等业务 Activity；
 * 这些同名方法只把请求转交给对应 Activity，不在本类重复修改消息状态。
 * 组装来源见 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#init(org.apache.rocketmq.proxy.processor.MessagingProcessor)}。
 * <p>本例裁剪生命周期聚合、设置/通道管理、事务和遥测；各 Activity 直接调用同进程 Broker 的 Processor，
 * 不复制官方 MessagingProcessor 到 Remoting/集群的全部适配层。本例扩展方法在各自的注释中单独标明。
 */
public class DefaultGrpcMessagingActivity implements GrpcMessagingActivity {
    /**
     * 持有关系对照 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#routeActivity}；负责 {@link RouteActivity} 这一类请求。
     */
    private final RouteActivity routeActivity;

    /**
     * 持有关系对照 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#sendMessageActivity}；负责 {@link SendMessageActivity} 这一类请求。
     */
    private final SendMessageActivity sendMessageActivity;

    /**
     * 持有关系对照 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#receiveMessageActivity}；负责 {@link ReceiveMessageActivity} 这一类请求。
     */
    private final ReceiveMessageActivity receiveMessageActivity;

    /**
     * 持有关系对照 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#ackMessageActivity}；负责 {@link AckMessageActivity} 这一类请求。
     */
    private final AckMessageActivity ackMessageActivity;

    /**
     * 持有关系对照 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#changeInvisibleDurationActivity}；负责 {@link ChangeInvisibleDurationActivity} 这一类请求。
     */
    private final ChangeInvisibleDurationActivity changeInvisibleDurationActivity;

    /**
     * 持有关系对照 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#forwardMessageToDLQActivity}；负责 {@link ForwardMessageToDLQActivity} 这一类请求。
     */
    private final ForwardMessageToDLQActivity forwardMessageToDLQActivity;

    /**
     * 持有关系对照 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#clientActivity}；负责 {@link ClientActivity} 这一类请求。
     */
    private final ClientActivity clientActivity;

    /**
     * 组装业务 Activity，来源见 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#init(org.apache.rocketmq.proxy.processor.MessagingProcessor)}。
     * 本例以同一个 BrokerController 传入各 Activity；不创建官方设置、通道及生命周期聚合组件。
     */
    public DefaultGrpcMessagingActivity(BrokerController brokerController) {
        this.routeActivity = new RouteActivity(brokerController);
        this.sendMessageActivity = new SendMessageActivity(brokerController);
        this.receiveMessageActivity = new ReceiveMessageActivity(brokerController);
        this.ackMessageActivity = new AckMessageActivity(brokerController);
        this.changeInvisibleDurationActivity =
                new ChangeInvisibleDurationActivity(brokerController);
        this.forwardMessageToDLQActivity = new ForwardMessageToDLQActivity(brokerController);
        this.clientActivity = new ClientActivity(brokerController);
    }

    /**
     * 查询 Topic 路由并合并本例消费配置。
     * 职责参考 {@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#queryRoute(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.QueryRouteRequest)}；本例合并为 getConfig，不是官方同名接口，响应字段也不相同。
     * 本例下一步：{@link com.xhj.mq.proxy.grpc.v2.route.RouteActivity#getConfig}。
     */
    @Override
    public CompletableFuture<GetConfigResponse> getConfig(GetConfigRequest request) {
        return routeActivity.getConfig(request);
    }

    /**
     * 接收生产者请求，保存一条消息并返回回执。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#sendMessage(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.SendMessageRequest)}。
     * 本例下一步：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}。
     */
    @Override
    public CompletableFuture<SendMessageResponse> sendMessage(SendMessageRequest request) {
        return sendMessageActivity.sendMessage(request);
    }

    /**
     * 领取一批消息，建立本次领取身份。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#receiveMessage(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.ReceiveMessageRequest, io.grpc.stub.StreamObserver)}。官方使用 StreamObserver 返回流式响应，本例返回包含批次的 unary 响应 Future。
     * 本例下一步：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}。
     */
    @Override
    public CompletableFuture<ReceiveMessageResponse> receiveMessage(ReceiveMessageRequest request) {
        return receiveMessageActivity.receiveMessage(request);
    }

    /**
     * 确认当前消费组对本次领取的处理结果。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#ackMessage(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.AckMessageRequest)}。
     * 本例下一步：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}。
     */
    @Override
    public CompletableFuture<AckMessageResponse> ackMessage(AckMessageRequest request) {
        return ackMessageActivity.ackMessage(request);
    }

    /**
     * 调整本次领取的不可见时长并返回替代凭据；失败重试和续期共用此操作。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#changeInvisibleDuration(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.ChangeInvisibleDurationRequest)}。
     * 本例下一步：{@link com.xhj.mq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity#changeInvisibleDuration}。
     */
    @Override
    public CompletableFuture<ChangeInvisibleDurationResponse> changeInvisibleDuration(
            ChangeInvisibleDurationRequest request) {
        return changeInvisibleDurationActivity.changeInvisibleDuration(request);
    }

    /**
     * 保存当前消费组的死信诊断。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#forwardMessageToDeadLetterQueue(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.ForwardMessageToDeadLetterQueueRequest)}。
     * 本例下一步：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}。
     */
    @Override
    public CompletableFuture<ForwardMessageToDeadLetterQueueResponse>
            forwardMessageToDeadLetterQueue(ForwardMessageToDeadLetterQueueRequest request) {
        return forwardMessageToDLQActivity.forwardMessageToDeadLetterQueue(request);
    }

    /**
     * 登记或刷新消费者实例的存活期限。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#heartbeat(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.HeartbeatRequest)}。
     * 本例下一步：{@link com.xhj.mq.proxy.grpc.v2.client.ClientActivity#heartbeat}。
     */
    @Override
    public CompletableFuture<HeartbeatResponse> heartbeat(HeartbeatRequest request) {
        return clientActivity.heartbeat(request);
    }

    /**
     * 移除当前消费者实例的登记。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.DefaultGrpcMessagingActivity#notifyClientTermination(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.NotifyClientTerminationRequest)}。
     * 本例下一步：{@link com.xhj.mq.proxy.grpc.v2.client.ClientActivity#notifyClientTermination}。
     */
    @Override
    public CompletableFuture<NotifyClientTerminationResponse> notifyClientTermination(
            NotifyClientTerminationRequest request) {
        return clientActivity.notifyClientTermination(request);
    }
}
