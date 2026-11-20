package com.xhj.mq.model.consumer;

import lombok.Data;

/**
 * ConsumerRegistration
 *
 * @author XJks
 * @description 客户端在 Broker 的心跳登记；不代表独占队列，不跨进程恢复。
 */
@Data
public final class ConsumerRegistration {
    /**
     * 客户端已登记的消费组。
     */
    private final String group;

    /**
     * 客户端选择的 Topic，不能在同一登记中悄悄切换。
     */
    private final String topic;

    /**
     * Broker 单调时钟上的失效时间，单位为纳秒。
     */
    private final long expiresAt;
}
