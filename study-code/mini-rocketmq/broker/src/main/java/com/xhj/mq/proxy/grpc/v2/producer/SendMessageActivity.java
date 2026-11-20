package com.xhj.mq.proxy.grpc.v2.producer;

import static com.xhj.mq.protocol.converter.BrokerProtocolConverter.toProtocolSendReceipt;
import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toMessage;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.SendMessageRequest;
import com.xhj.mq.protocol.SendMessageResponse;
import com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.CompletableFuture;

/**
 * SendMessageActivity
 *
 * @author XJks
 * @description 对照上游同名 Activity，负责请求校验、协议模型转换与核心 Processor 调用。
 * <p>源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.producer.SendMessageActivity}。
 * 官方继承 {@link org.apache.rocketmq.proxy.grpc.v2.AbstractMessagingActivity} 并使用 MessagingProcessor；
 * 本例裁剪该公共父类的设置与通道设施，直接调用同进程 BrokerController 的 Processor。
 */
@Slf4j
public class SendMessageActivity {
    /**
     * 本地 Broker 装配入口；Activity 不持有投递状态或存储快照。
     */
    private final BrokerController brokerController;

    /**
     * 组装本例的本地 Broker 通道。
     */
    public SendMessageActivity(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 接收生产者请求，保存一条消息并返回回执。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.SendMessageRequest)}。
     * 本例核心处理：{@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}；结果交回 Application，状态异常不在此转换成 SDK 异常。
     *
     * TODO:发送请求只包含生产者提供的 Message，不包含目标消费者组。
     *   本方法调用 {@link com.xhj.mq.protocol.converter.ProtocolValueConverter#toMessage(com.xhj.mq.protocol.Message)}，把协议 message.message_group 还原成 Message.messageGroup，再交给 SendMessageProcessor；不是在此创建一个消费分组。
     */
    public CompletableFuture<SendMessageResponse> sendMessage(SendMessageRequest request) {
        CompletableFuture<SendMessageResponse> responseFuture = new CompletableFuture<>();
        try {

            // 1. 读取请求并转换消息；生产者不指定保存编号或消费凭据。
            if (!request.hasMessage()) {
                throw new IllegalArgumentException("生产者必须提供需要保存的消息");
            }
            Message message = toMessage(request.getMessage());
            log.info(
                    "RPC_SEND_REQUEST topic={} bodyBytes={}",
                    message.getTopic(),
                    message.getBodySize());

            // 2. Broker 选择队列，追加消息与各组进度，保存成功才返回回执。
            SendReceipt receipt = brokerController.getSendMessageProcessor().sendMessage(message);

            // 3. 转换已完成的保存结果，再组装生成的响应类型。
            com.xhj.mq.protocol.SendReceipt protocolReceipt = toProtocolSendReceipt(receipt);
            SendMessageResponse response =
                    SendMessageResponse.newBuilder()
                            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, "OK"))
                            .setReceipt(protocolReceipt)
                            .build();
            responseFuture.complete(response);

        } catch (Throwable throwable) {
            responseFuture.completeExceptionally(throwable);
        }
        return responseFuture;
    }
}
