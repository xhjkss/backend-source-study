package com.xhj.mq.config;

import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.store.MessageStore;
import com.xhj.mq.store.config.MessageStoreConfig;

import lombok.Builder;
import lombok.Data;
import lombok.Singular;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

/**
 * BrokerConfig
 *
 * @author XJks
 * @description Broker 的启动配置，汇集资源参数、Topic 定义和消费组订阅；构造后不可修改。
 */
@Data
@Builder
public final class BrokerConfig {
    /**
     * 服务端磁盘存储；可注入 MessageStore 进行核心行为测试，不提供内存/磁盘选择。
     * 一个运行中的 Broker 独占此实例；不经 proto 发送给客户端。
     */
    @Builder.Default
    private final MessageStore messageStore =
            new DefaultMessageStore(MessageStoreConfig.builder().build());

    /**
     * Broker 身份；固定多节点部署应显式命名，各节点不能重名。
     */
    @Builder.Default
    private final String brokerName = UUID.randomUUID().toString();

    /**
     * 启动时登记的消费组与订阅关系，具体定义见 {@link SubscriptionGroupConfig}；各组地位相同，没有默认组。
     * 空列表表示目前没有消费组，生产者仍可向已定义的 Topic 发送消息。
     */
    @Singular("consumerGroup")
    private final List<SubscriptionGroupConfig> consumerGroups;

    /**
     * 当前登记消费者的数量上限，避免失联客户端无限占用登记表。
     */
    @Builder.Default
    private final int maxConsumers = 1000;

    /**
     * 本 Broker 承载的 Topic；消息类型与队列数量分别在 {@link TopicConfig} 中定义。
     */
    @Singular("topic")
    private final List<TopicConfig> topics;

    /**
     * 原消息最大保留条数，已确认消息也占用。
     */
    @Builder.Default
    private final int capacity = 1000;

    /**
     * 单条正文的最大字节数。
     */
    @Builder.Default
    private final int maxMessageBytes = 1024 * 1024;

    /**
     * 原消息正文的总字节上限。
     */
    @Builder.Default
    private final long maxStoredBytes = 16 * 1024 * 1024;

    /**
     * 独立的死信记录条数上限；正文复用不可变 Message。
     */
    @Builder.Default
    private final int deadLetterCapacity = 1000;

    /**
     * 尝试上限，包含首次；Broker 按新领取次数比较，FIFO SDK 按本地视图中的次数比较。
     * 两端计数不逐次同步，不表示跨消费者失联后业务调用的精确总数。
     */
    @Builder.Default
    private final int maxAttempts = 3;

    /**
     * 领取后暂时不允许再次投递的时间。
     */
    @Builder.Default
    private final Duration invisibleDuration = Duration.ofSeconds(30);

    /**
     * 失败到下一次尝试的间隔；普通和定时消息由服务端重投，FIFO 在客户端重试。
     */
    @Builder.Default
    private final Duration retryDelay = Duration.ofMillis(50);
}
