package com.xhj.mq.config;

import lombok.Builder;
import lombok.Data;

import java.time.Duration;

/**
 * ConsumerConfig
 *
 * @author XJks
 * @description 消费线程、缓存与续期配置；FIFO 顺序不是靠线程数量决定的。
 */
@Data
@Builder
public final class ConsumerConfig {
    /**
     * 消费工作池线程数；工作池执行监听器和消费结果请求，定时器及接收线程另算。
     */
    @Builder.Default
    private final int consumeWorkerThreadCount = 2;

    /**
     * 每队列最多缓存的消息数，包含执行中和等待重试/确认的消息。
     */
    @Builder.Default
    private final int cachedMessageCountPerQueue = 16;

    /**
     * 每队列缓存正文的总字节上限，必须能容纳 Broker 允许的单条消息。
     */
    @Builder.Default
    private final long cachedMessageBytesPerQueue = 1024 * 1024;

    /**
     * 一次接收的最大条数；本实现最多 64 条。
     */
    @Builder.Default
    private final int receiveBatchSize = 16;

    /**
     * FIFO 同一批次是否允许不同 messageGroup 分别推进。
     */
    @Builder.Default
    private final boolean fifoConsumeAccelerator = false;

    /**
     * 消费者 SDK 是否为已领取但尚未结束的消息申请延长不可见期限。
     */
    @Builder.Default
    private final boolean autoRenew = true;

    /**
     * 心跳与领取凭据续期检查任务的调度间隔，必须小于不可见时间的一半。
     * <p>同一周期结束后还唤醒接收检查；采用固定延迟，阻塞 RPC 会使实际两轮起点间隔变长。
     */
    @Builder.Default
    private final Duration heartbeatAndReceiptRenewalInterval = Duration.ofMillis(10);

    /**
     * 同一次领取允许 SDK 自动续期的累计时长，从首次登记计算，不因续期重置；超过后旧业务可能与新的领取重叠。
     */
    @Builder.Default
    private final Duration maxRenewDuration = Duration.ofMinutes(5);
}
