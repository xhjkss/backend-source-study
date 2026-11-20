package com.xhj.mq.protocol.converter;

import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toMessage;
import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toMessageQueue;

import com.xhj.mq.client.java.message.MessageViewImpl;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.model.route.TopicRouteData;
import com.xhj.mq.protocol.GetConfigResponse;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * ClientProtocolConverter
 *
 * @author XJks
 * @description 将 Broker 的协议响应转换为 SDK 保存回执、消费者领取结果和死信记录；不创建服务端配置或存储。
 * <p>这里只转换对象字段；Protobuf 字节编解码由生成代码与 gRPC 完成。
 */
public final class ClientProtocolConverter {
    /**
     * 失败诊断最多保留的字符数；完整异常仍由客户端本地保留。
     */
    private static final int MAX_FAILURE_DESCRIPTION_LENGTH = 2048;

    /**
     * 工具类不创建实例。
     */
    private ClientProtocolConverter() {}

    /**
     * 转换发送结果，不代表消息已消费。
     */
    public static SendReceipt toSendReceipt(com.xhj.mq.protocol.SendReceipt receipt) {
        return new SendReceipt(
                receipt.getMessageId(),
                toMessageQueue(receipt.getMessageQueue()),
                receipt.getOffset());
    }

    /**
     * 将已解析的响应交给 SDK 监听器；不是从网络字节转换。
     *
     * TODO:SDK 接收链由 ClientManagerImpl.receive 进入本方法；{@link com.xhj.mq.protocol.converter.ProtocolValueConverter#toMessage} 还原嵌套 Message，new MessageViewImpl 持有它。
     *   因此消费者可从 messageView.getMessage().getMessageGroup() 读到生产者原先指定的顺序键；本方法不使用 consumerGroup 填这个字段。
     */
    public static MessageView toMessageView(com.xhj.mq.protocol.MessageView messageView) {
        // TODO:位置 0 是第一条记录。必须先检查字段存在，不能把缺失的位置当成 0。
        if (!messageView.hasMessage()
                || !messageView.hasQueueOffset()
                || messageView.getQueueOffset() < 0
                || messageView.getMessageId().isBlank()
                || messageView.getBrokerName().isBlank()
                || messageView.getQueueId() < 0
                || messageView.getReceiptHandle().isBlank()
                || messageView.getDeliveryAttempt() < 1) {
            throw new IllegalArgumentException("Broker 返回的领取结果缺少有效的消息身份、位置或凭据");
        }
        MessageQueue messageQueue =
                new MessageQueue(
                        messageView.getBrokerName(),
                        messageView.getMessage().getTopic(),
                        messageView.getQueueId());
        ReceiptHandle receiptHandle =
                new ReceiptHandle(
                        messageQueue, messageView.getQueueOffset(), messageView.getReceiptHandle());
        return new MessageViewImpl(
                messageView.getMessageId(),
                toMessage(messageView.getMessage()),
                receiptHandle,
                messageView.getDeliveryAttempt());
    }

    /**
     * 限制失败描述长度，避免异常文本占满网络请求。
     */
    public static String describeFailure(Throwable throwable) {
        if (throwable == null) {
            return "";
        }
        String text = throwable.getClass().getName() + ": " + throwable.getMessage();
        return text.substring(0, Math.min(MAX_FAILURE_DESCRIPTION_LENGTH, text.length()));
    }

    /**
     * 将已验证的协议配置转换为本地路由模型，不执行查询、合并或缓存操作。
     */
    public static TopicRouteData toTopicRouteData(
            GetConfigResponse config,
            List<MessageQueue> messageQueueList,
            Map<String, String> brokerName2Endpoint) {
        TopicRouteData topicRouteData =
                TopicRouteData.builder()
                        .topic(config.getTopic())
                        .messageType(MessageType.valueOf(config.getMessageType().name()))
                        .consumerGroups(Set.copyOf(config.getConsumerGroupsList()))
                        .messageQueues(messageQueueList)
                        .brokerName2Endpoint(brokerName2Endpoint)
                        .maxMessageBytes(config.getMaxMessageBytes())
                        .maxAttempts(config.getMaxAttempts())
                        .invisibleDuration(
                                ProtocolValueConverter.toDuration(config.getInvisibleDuration()))
                        .retryDelay(ProtocolValueConverter.toDuration(config.getRetryDelay()))
                        .build();
        return topicRouteData;
    }
}
