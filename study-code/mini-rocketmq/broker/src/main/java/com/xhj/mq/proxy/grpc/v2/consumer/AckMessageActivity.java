package com.xhj.mq.proxy.grpc.v2.consumer;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.protocol.AckMessageRequest;
import com.xhj.mq.protocol.AckMessageResponse;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletableFuture;

/**
 * AckMessageActivity
 *
 * @author XJks
 * @description 对照上游同名 Activity，负责请求校验、协议模型转换与核心 Processor 调用。
 * <p>源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.consumer.AckMessageActivity}。
 * 官方继承 {@link org.apache.rocketmq.proxy.grpc.v2.AbstractMessagingActivity} 并使用 MessagingProcessor；
 * 本例裁剪该公共父类的设置与通道设施，直接调用同进程 BrokerController 的 Processor。
 */
@Slf4j
public class AckMessageActivity {
    /**
     * 本地 Broker 装配入口；Activity 不持有投递状态或存储快照。
     */
    private final BrokerController brokerController;

    /**
     * 组装本例的本地 Broker 通道。
     */
    public AckMessageActivity(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 确认当前消费组对本次领取的处理结果。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.AckMessageRequest)}。
     * 本例核心处理：{@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}；结果交回 Application，状态异常不在此转换成 SDK 异常。
     */
    public CompletableFuture<AckMessageResponse> ackMessage(AckMessageRequest request) {
        CompletableFuture<AckMessageResponse> responseFuture = new CompletableFuture<>();
        try {

            // 1. 读取组和令牌，将不透明令牌还原为 Broker 当前识别的领取凭据。
            String group = request.getConsumerGroup();
            ReceiptHandle receiptHandle =
                    brokerController.findReceiptHandle(group, request.getReceiptHandle());

            // 2. Broker 在自己的锁内复核凭据与期限，再保存本组的确认进度。
            log.info(
                    "RPC_ACK_REQUEST group={} queue={} offset={}",
                    group,
                    receiptHandle.getMessageQueue(),
                    receiptHandle.getOffset());
            brokerController.getAckMessageProcessor().ackMessage(group, receiptHandle);

            // 3. 确认方法正常返回后，才交回成功响应。
            AckMessageResponse response =
                    AckMessageResponse.newBuilder()
                            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, "OK"))
                            .build();
            responseFuture.complete(response);

        } catch (Throwable throwable) {
            responseFuture.completeExceptionally(throwable);
        }
        return responseFuture;
    }
}
