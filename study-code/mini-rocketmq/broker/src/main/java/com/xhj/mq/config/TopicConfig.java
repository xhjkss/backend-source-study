package com.xhj.mq.config;

import com.xhj.mq.model.message.MessageType;

import lombok.Builder;
import lombok.Data;

/**
 * TopicConfig
 *
 * @author XJks
 * @description 一个 Topic 的固定配置；由 {@link BrokerConfig} 汇集，消息类型不属于整个 Broker。
 * <p>队列编号在每个 Topic 内从 0 开始。这里的队列数量仅表示当前 Broker 承载的数量。
 */
@Data
@Builder
public final class TopicConfig {
    /**
     * Topic 名称，同一 Broker 内不能重复。
     */
    private final String topicName;

    /**
     * 本 Topic 接受的消息类型；不是消费者线程池的并发度。
     */
    @Builder.Default
    private final MessageType messageType = MessageType.NORMAL;

    /**
     * 当前 Broker 为本 Topic 创建的队列数量。
     */
    @Builder.Default
    private final int queueCount = 1;
}
