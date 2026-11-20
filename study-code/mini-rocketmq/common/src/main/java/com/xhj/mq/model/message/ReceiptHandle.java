package com.xhj.mq.model.message;

import lombok.Data;

/**
 * ReceiptHandle
 *
 * @author XJks
 * @description Broker 返回给消费者 SDK 的领取凭据；后续确认或续期请求携带它，与生产者的发送回执不同。
 * <p>这是本模块的 Java 模型；网络请求只传其中的 deliveryId 令牌，由 Broker 查回完整凭据。
 * 每次领取或续期产生新令牌；它不是 RocketMQ 原版线上凭据的编码。过期或已被替换的凭据不能确认新的领取。
 */
@Data
public final class ReceiptHandle {
    /**
     * 本次领取的队列。
     */
    private final MessageQueue messageQueue;

    /**
     * 本次领取的消息位置。
     */
    private final long offset;

    /**
     * 每次领取生成的独立标识，不能用可重复的业务编号替代。
     */
    private final String deliveryId;
}
