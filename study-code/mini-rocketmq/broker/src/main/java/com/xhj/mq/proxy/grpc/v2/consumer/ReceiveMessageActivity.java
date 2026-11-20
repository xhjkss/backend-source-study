package com.xhj.mq.proxy.grpc.v2.consumer;

import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toMessageQueue;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.ReceiveMessageRequest;
import com.xhj.mq.protocol.ReceiveMessageResponse;
import com.xhj.mq.protocol.converter.BrokerProtocolConverter;
import com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * ReceiveMessageActivity
 *
 * @author XJks
 * @description 对照上游同名 Activity，负责请求校验、协议模型转换与核心 Processor 调用。
 * <p>源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.consumer.ReceiveMessageActivity}。
 * 官方继承 {@link org.apache.rocketmq.proxy.grpc.v2.AbstractMessagingActivity} 并使用 MessagingProcessor；
 * 本例裁剪该公共父类的设置与通道设施，直接调用同进程 BrokerController 的 Processor。
 */
@Slf4j
public class ReceiveMessageActivity {
    /**
     * 本地 Broker 装配入口；Activity 不持有投递状态或存储快照。
     */
    private final BrokerController brokerController;

    /**
     * 组装本例的本地 Broker 通道。
     */
    public ReceiveMessageActivity(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 领取一批消息，建立本次领取身份。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.ReceiveMessageRequest, io.grpc.stub.StreamObserver)}。官方使用 StreamObserver 返回流式响应，本例返回包含批次的 unary 响应 Future。
     * 本例核心处理：{@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage}；结果交回 Application，状态异常不在此转换成 SDK 异常。
     *
     * TODO:request.consumer_group 用于选择哪组消费进度；它不覆盖返回消息里的 message_group。
     *   {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage} 读取原 StoredMessage，创建包含原 Message 的领取视图；本方法再经 {@link com.xhj.mq.protocol.converter.BrokerProtocolConverter#toProtocolMessageView} 返回完整内容，因此同一批可以包含多个消息组。
     */
    public CompletableFuture<ReceiveMessageResponse> receiveMessage(ReceiveMessageRequest request) {
        CompletableFuture<ReceiveMessageResponse> responseFuture = new CompletableFuture<>();
        try {

            // 1. 读取本次领取的组、队列及容量预算，不在响应 Builder 中触发领取。
            String group = request.getConsumerGroup();
            MessageQueue messageQueue = toMessageQueue(request.getMessageQueue());
            int batchSize = request.getBatchSize();
            long maxBytes = request.getMaxBytes();

            // 2. Broker 校验当前组进度，为实际选中的消息建立有期限的领取。
            List<MessageView> messageViewList =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(group, messageQueue, batchSize, maxBytes);
            if (!messageViewList.isEmpty()) {
                log.info(
                        "RPC_RECEIVE_RESPONSE group={} queue={} returned={}",
                        group,
                        messageQueue,
                        messageViewList.size());
            }

            // 3. 逐项转换同一批领取结果，再组装响应。
            List<com.xhj.mq.protocol.MessageView> protocolMessageViewList =
                    messageViewList.stream()
                            .map(BrokerProtocolConverter::toProtocolMessageView)
                            .toList();
            ReceiveMessageResponse response =
                    ReceiveMessageResponse.newBuilder()
                            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, "OK"))
                            .addAllMessages(protocolMessageViewList)
                            .build();
            responseFuture.complete(response);

        } catch (Throwable throwable) {
            responseFuture.completeExceptionally(throwable);
        }
        return responseFuture;
    }
}
