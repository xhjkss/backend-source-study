package com.xhj.mq.model.route;

import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageType;

import lombok.Data;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * TopicRouteData
 *
 * @author XJks
 * @description 一个 Topic 的不可变路由快照，包含队列、所属 Broker 的地址和该 Topic 的消费参数。
 * <p>{@code com.xhj.mq.client.java.route.TopicRouteManager} 查询服务端后组装本对象；数据中不包含 Channel、Stub 或运行中的消费者。
 * 一个快照可以列出多个 Broker，不要求其他 Topic 具有相同的 Broker 集合或消息类型。
 * <p>类名对应上游路由概念；本例保存 GetConfig 汇集出的固定 Broker 队列与消费策略，不包含运行中的连接。
 *
 * <p>源码对照：{@code org.apache.rocketmq.client.java.route.TopicRouteData 上游 TopicRouteData}。
 */
@Data
public final class TopicRouteData {
    /**
     * 本路由描述的 Topic。
     */
    private final String topic;

    /**
     * 本 Topic 的消息类型，各个承载节点必须一致。
     */
    private final MessageType messageType;

    /**
     * 各承载节点已配置的订阅组；本例要求同一 Topic 的组集合一致。
     */
    private final Set<String> consumerGroups;

    /**
     * 本 Topic 的全部队列，按 Broker 名称和队列编号排列。
     */
    private final List<MessageQueue> messageQueues;

    /**
     * Broker 逻辑名称到远端地址；用于把队列身份转换为通信目标。
     */
    private final Map<String, String> brokerName2Endpoint;

    /**
     * 单条正文上限，单位为字节。
     */
    private final int maxMessageBytes;

    /**
     * Broker 返回的尝试上限，包含首次；FIFO SDK 从领取响应的起始值在本地递增比较。
     * 本地尝试不逐次写回 Broker，最终转死信才报告。
     */
    private final int maxAttempts;

    /**
     * 首次领取的不可见时长。
     */
    private final Duration invisibleDuration;

    /**
     * 消费失败后再次尝试的间隔。
     */
    private final Duration retryDelay;

    /**
     * 复制已校验的路由数据，不在模型中解析 RPC 响应或查询网络。
     */
    @lombok.Builder
    public TopicRouteData(
            String topic,
            MessageType messageType,
            Set<String> consumerGroups,
            List<MessageQueue> messageQueues,
            Map<String, String> brokerName2Endpoint,
            int maxMessageBytes,
            int maxAttempts,
            Duration invisibleDuration,
            Duration retryDelay) {
        this.topic = topic;
        this.messageType = messageType;
        this.consumerGroups = Set.copyOf(consumerGroups);
        this.messageQueues = List.copyOf(messageQueues);
        this.brokerName2Endpoint = Map.copyOf(brokerName2Endpoint);
        this.maxMessageBytes = maxMessageBytes;
        this.maxAttempts = maxAttempts;
        this.invisibleDuration = invisibleDuration;
        this.retryDelay = retryDelay;
    }
}
