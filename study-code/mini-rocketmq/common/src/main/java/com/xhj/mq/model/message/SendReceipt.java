package com.xhj.mq.model.message;

import lombok.Data;

/**
 * SendReceipt
 *
 * @author XJks
 * @description Broker 接受发送后返回的消息编号和保存位置；不代表消费已经成功。
 */
@Data
public final class SendReceipt {
    /**
     * 本次成功追加分配的消息编号，不用于业务去重。
     */
    private final String messageId;

    /**
     * 消息保存的队列。
     */
    private final MessageQueue messageQueue;

    /**
     * 队列中从零开始的原消息位置；延迟消息到期后仍使用此位置，不按投递顺序重新编号。
     */
    private final long offset;
}
