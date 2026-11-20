package com.xhj.mq.model.message;

import lombok.AccessLevel;
import lombok.Data;
import lombok.Setter;

/**
 * MessageView
 *
 * @author XJks
 * @description 消费者收到的消息内容、消息编号和本次投递凭据。
 * <p>Broker 仍保存原始消息；收到这个对象不等于消息已被确认。
 */
@Data
public class MessageView {
    /**
     * Broker 为原始消息分配的编号。
     */
    private final String messageId;

    /**
     * 不可变的消息内容。
     */
    private final Message message;

    /**
     * 这次领取的确认依据。
     */
    private final ReceiptHandle receiptHandle;

    /**
     * 领取响应给出的起始尝试次数；从 1 开始。SDK 可在自己的实现类中管理后续本地尝试。
     * 它不是 Broker 内部状态对象；本地改值不向服务端写入。
     */
    @Setter(AccessLevel.NONE)
    protected int deliveryAttempt;

    /**
     * 从 Broker 响应创建领取视图；本地业务诊断从空值开始。
     */
    public MessageView(
            String messageId, Message message, ReceiptHandle receiptHandle, int deliveryAttempt) {
        this.messageId = messageId;
        this.message = message;
        this.receiptHandle = receiptHandle;
        this.deliveryAttempt = deliveryAttempt;
    }
}
