package com.xhj.mq.proxy.grpc.v2.client;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.HeartbeatRequest;
import com.xhj.mq.protocol.HeartbeatResponse;
import com.xhj.mq.protocol.NotifyClientTerminationRequest;
import com.xhj.mq.protocol.NotifyClientTerminationResponse;
import com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletableFuture;

/**
 * ClientActivity
 *
 * @author XJks
 * @description 对照上游同名 Activity，负责请求校验、协议模型转换与核心 Processor 调用。
 * <p>源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.client.ClientActivity}。
 * 官方继承 {@link org.apache.rocketmq.proxy.grpc.v2.AbstractMessagingActivity} 并使用 MessagingProcessor；
 * 本例裁剪该公共父类的设置与通道设施，直接调用同进程 BrokerController 的 Processor。
 */
@Slf4j
public class ClientActivity {
    /**
     * 本地 Broker 装配入口；Activity 不持有投递状态或存储快照。
     */
    private final BrokerController brokerController;

    /**
     * 组装本例的本地 Broker 通道。
     */
    public ClientActivity(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 登记或刷新消费者实例的存活期限。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.client.ClientActivity#heartbeat(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.HeartbeatRequest)}。
     * 本例核心处理：{@link com.xhj.mq.broker.processor.ClientManageProcessor#heartBeat}；结果交回 Application，状态异常不在此转换成 SDK 异常。
     */
    public CompletableFuture<HeartbeatResponse> heartbeat(HeartbeatRequest request) {
        CompletableFuture<HeartbeatResponse> responseFuture = new CompletableFuture<>();
        try {

            // 1. 读取本消费者实例的组、Topic 与 clientId。
            String group = request.getConsumerGroup();
            String topic = request.getTopic();
            String clientId = request.getClientId();

            // 2. Broker 登记或刷新实例租期，不将队列独占绑定给这个实例。
            brokerController.getClientManageProcessor().heartBeat(group, topic, clientId);

            // 3. 登记成功后交回响应。
            HeartbeatResponse response =
                    HeartbeatResponse.newBuilder()
                            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, "OK"))
                            .build();
            responseFuture.complete(response);

        } catch (Throwable throwable) {
            responseFuture.completeExceptionally(throwable);
        }
        return responseFuture;
    }

    /**
     * 移除当前消费者实例的登记。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.client.ClientActivity#notifyClientTermination(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.NotifyClientTerminationRequest)}。
     * 本例核心处理：{@link com.xhj.mq.broker.processor.ClientManageProcessor#unregisterClient}；结果交回 Application，状态异常不在此转换成 SDK 异常。
     */
    public CompletableFuture<NotifyClientTerminationResponse> notifyClientTermination(
            NotifyClientTerminationRequest request) {
        CompletableFuture<NotifyClientTerminationResponse> responseFuture =
                new CompletableFuture<>();
        try {

            // 1. 读取请求注销登记的实例编号。
            String clientId = request.getClientId();

            // 2. Broker 删除该实例的心跳登记；消息领取仍按自己的凭据和期限判断。
            brokerController.getClientManageProcessor().unregisterClient(clientId);

            // 3. 注销方法正常结束后交回响应。
            NotifyClientTerminationResponse response =
                    NotifyClientTerminationResponse.newBuilder()
                            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, "OK"))
                            .build();
            responseFuture.complete(response);

        } catch (Throwable throwable) {
            responseFuture.completeExceptionally(throwable);
        }
        return responseFuture;
    }
}
