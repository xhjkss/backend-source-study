package com.xhj.mq.protocol.converter;

import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toProtocolMessage;
import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toProtocolQueue;

import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.protocol.Message;
import com.xhj.mq.protocol.MessageQueue;

/**
 * BrokerProtocolConverter
 *
 * @author XJks
 * @description 将 Broker 的保存回执、消费者领取结果和死信记录转换为协议响应；不参与路由和存储。
 * <p>这里只转换对象字段；Protobuf 字节编解码由生成代码与 gRPC 完成。
 */
public final class BrokerProtocolConverter {
    /**
     * 工具类不创建实例。
     */
    private BrokerProtocolConverter() {}

    /**
     * 转换发送结果。
     */
    public static com.xhj.mq.protocol.SendReceipt toProtocolSendReceipt(SendReceipt receipt) {
        MessageQueue protocolQueue = toProtocolQueue(receipt.getMessageQueue());
        com.xhj.mq.protocol.SendReceipt protocolSendReceipt =
                com.xhj.mq.protocol.SendReceipt.newBuilder()
                        .setMessageId(receipt.getMessageId())
                        .setMessageQueue(protocolQueue)
                        .setOffset(receipt.getOffset())
                        .build();

        return protocolSendReceipt;
    }

    /**
     * Broker 将消息内容与本次领取结果交给消费者；生产者不能指定这里的编号和凭据。
     * <p>queue_offset 来自 {@link ReceiptHandle#offset}，不是响应列表中的排列位置。
     * 例如 Broker 按 [1,0] 返回 early、late，本方法仍分别写入保存位置 1、0，不改为 0、1。
     * {@link com.xhj.mq.model.message.MessageView} 和生成的协议 MessageView 是两种对象，位置含义保持一致。
     *
     * TODO:先将 messageView.message 交给 {@link com.xhj.mq.protocol.converter.ProtocolValueConverter#toProtocolMessage}，原 messageGroup 仍写在嵌套的 Message.message_group 中。
     *   外层 MessageView 另外增加消息编号、位置、凭据和尝试次数，不把消息组替换成消费组，也不要求消费者从正文重新推导分组。
     */
    public static com.xhj.mq.protocol.MessageView toProtocolMessageView(MessageView messageView) {
        ReceiptHandle receiptHandle = messageView.getReceiptHandle();
        Message protocolMessage = toProtocolMessage(messageView.getMessage());
        com.xhj.mq.protocol.MessageView protocolMessageView =
                com.xhj.mq.protocol.MessageView.newBuilder()
                        .setMessage(protocolMessage)
                        .setMessageId(messageView.getMessageId())
                        .setBrokerName(receiptHandle.getMessageQueue().getBrokerName())
                        .setQueueId(receiptHandle.getMessageQueue().getQueueId())
                        .setQueueOffset(receiptHandle.getOffset())
                        .setReceiptHandle(receiptHandle.getDeliveryId())
                        .setDeliveryAttempt(messageView.getDeliveryAttempt())
                        .build();

        return protocolMessageView;
    }
}
