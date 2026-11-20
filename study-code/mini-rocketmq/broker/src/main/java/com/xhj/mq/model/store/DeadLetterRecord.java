package com.xhj.mq.model.store;

import lombok.Data;

/**
 * DeadLetterRecord
 *
 * @author XJks
 * @description 死信通过队列和位置引用原文，避免在 JSON 中重复保存正文。
 * <p>topic + queueId + offset 指向 MessageQueueState.messages[offset]；
 * consumerGroup 表示哪个组用完次数；deadLetterId 与该组 MessageConsumeProgress.deadLetterId 对应。
 * 保存此记录与把该组 acknowledged 改为 true 是两个分别持久保存的步骤。
 * 这不是 RocketMQ 的 %DLQ% 主题或 CommitLog 文件格式。
 */
@Data
public final class DeadLetterRecord {
    /**
     * 队列所属 Topic；queueId 只在一个 Topic 内唯一。
     */
    private String topic;

    /**
     * 死信编号。
     */
    private String deadLetterId;

    /**
     * 失败发生的消费组。
     */
    private String consumerGroup;

    /**
     * 原消息队列。
     */
    private int queueId;

    /**
     * 原消息位置。
     */
    private long offset;

    /**
     * 达到上限的处理尝试次数；FIFO 来自 SDK 最终报告，可能大于 MessageConsumeProgress.deliveryAttempt。
     * 普通/延迟消息来自服务端领取次数；都不能用作跨进程精确的业务执行统计。
     */
    private int deliveryAttempts;

    /**
     * 转死信时的诊断文本；SDK 可能没有上报原因，Broker 在保存或恢复时补充未知原因说明，不伪造监听器异常。
     */
    private String failure;
}
