package com.xhj.mq.config;

import com.xhj.mq.broker.BrokerController;

import lombok.Builder;
import lombok.Data;
import lombok.Singular;

import java.util.Set;

/**
 * SubscriptionGroupConfig
 *
 * @author XJks
 * @description 一个消费组的固定订阅定义；组与 Topic 是多对多关系，不存在 Broker 默认业务组。
 * <p>{@link BrokerConfig} 在启动时汇集这些定义；{@link BrokerController} 只为该组订阅的
 * {@link TopicConfig} 创建消费状态。同组消费者共享进度，不同组分别确认同一条原消息。
 * <p>本例只配置 Topic 名称，不实现 Tag 过滤或运行中变更订阅。重启时必须保持订阅不变。
 */
@Data
@Builder
public final class SubscriptionGroupConfig {
    /**
     * 消费组名称；不是消费者实例编号，也不是 FIFO 消息组。
     */
    private final String groupName;

    /**
     * 本组订阅的 Topic 名称；必须已在当前 Broker 定义，且至少订阅一个 Topic。
     */
    @Singular("topic")
    private final Set<String> topics;
}
