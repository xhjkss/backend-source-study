package com.xhj.mq.proxy.grpc.v2.producer;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueRequest;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueResponse;
import com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletableFuture;

/**
 * ForwardMessageToDLQActivity
 *
 * @author XJks
 * @description 对照上游同名 Activity，负责请求校验、协议模型转换与核心 Processor 调用。
 * <p>源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity}。
 * 官方继承 {@link org.apache.rocketmq.proxy.grpc.v2.AbstractMessagingActivity} 并使用 MessagingProcessor；
 * 本例裁剪该公共父类的设置与通道设施，直接调用同进程 BrokerController 的 Processor。
 * 将最终死信转移请求交给 Broker 处理器，并返回操作状态。
 */
@Slf4j
public class ForwardMessageToDLQActivity {
    /**
     * 本地 Broker 装配入口；Activity 不持有投递状态或存储快照。
     */
    private final BrokerController brokerController;

    /**
     * 组装本例的本地 Broker 通道。
     */
    public ForwardMessageToDLQActivity(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 保存当前消费组的死信诊断。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.ForwardMessageToDeadLetterQueueRequest)}。
     * 本例核心处理：{@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}；结果交回 Application，状态异常不在此转换成 SDK 异常。
     */
    public CompletableFuture<ForwardMessageToDeadLetterQueueResponse>
            forwardMessageToDeadLetterQueue(ForwardMessageToDeadLetterQueueRequest request) {
        CompletableFuture<ForwardMessageToDeadLetterQueueResponse> responseFuture =
                new CompletableFuture<>();
        try {

            // 1. 读取领取身份、最终尝试次数与失败诊断。
            String group = request.getConsumerGroup();
            ReceiptHandle receiptHandle =
                    brokerController.findReceiptHandle(group, request.getReceiptHandle());
            int deliveryAttempt = request.getDeliveryAttempt();
            String failure = request.getFailure();

            // 2. Broker 登记死信并保存；这一步不自动确认原消息，也不移动原正文。
            log.info(
                    "RPC_DEAD_LETTER_REQUEST group={} queue={} offset={} attempt={}",
                    group,
                    receiptHandle.getMessageQueue(),
                    receiptHandle.getOffset(),
                    deliveryAttempt);
            brokerController
                    .getSendMessageProcessor()
                    .forwardMessageToDeadLetterQueue(
                            group, receiptHandle, deliveryAttempt, failure);

            // 3. 返回转死信操作状态，不向客户端暴露 Broker 内部死信记录。
            ForwardMessageToDeadLetterQueueResponse response =
                    ForwardMessageToDeadLetterQueueResponse.newBuilder()
                            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, "OK"))
                            .build();
            responseFuture.complete(response);

        } catch (Throwable throwable) {
            responseFuture.completeExceptionally(throwable);
        }
        return responseFuture;
    }
}
