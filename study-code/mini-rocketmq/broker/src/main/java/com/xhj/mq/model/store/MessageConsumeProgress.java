package com.xhj.mq.model.store;

import lombok.Data;

/**
 * MessageConsumeProgress
 * <p>
 * TODO:
 *  这份数据保存在正式检查点的 group2Deliveries 中，而不是 CommitLog 或 ConsumeQueue 索引行。
 *  两个消费组可以引用同一条 Topic/queueId/offset，但各自有 deliveryAttempt、acknowledged 和 deadLetterId。
 *  Ack 先修改 acknowledged/acknowledgedDeliveryId，再保存检查点；保存成功前不能向消费者 SDK 承诺已确认。
 *  acknowledgedDeliveryId 是已确认令牌的去重依据，不等于恢复一个仍有效的未确认领取；当前 handle/期限留在运行状态中。
 * <p>
 * TODO:
 *  统一案例 search 领取 M1 时，本组该对象的 deliveryAttempt 从 0 变为 1；Ack 时 acknowledged 变为 true 并保存 acknowledgedDeliveryId。
 *  audit 对同一 M1 的对象仍是 deliveryAttempt=0、acknowledged=false；正文、原队列位置和两条组进度并没有合成同一个状态。
 *  操作前后三份完整 search 对象及 audit 对照见 {@link com.xhj.mq.store.StoreCheckpoint} 类注释，不只看几个字段猜变化。
 *
 * @author XJks
 * @description 某个消费组对一条原消息的持久化处理进度。
 * <p>所属组由 {@link BrokerState#group2Deliveries} 的键确定，Topic、队列与 offset 确定原消息。
 * {@link com.xhj.mq.model.consumer.MessageDeliveryState} 引用本对象，领取与确认直接修改这一份进度。
 */
@Data
public final class MessageConsumeProgress {
    /**
     * 队列所属 Topic；queueId 只在一个 Topic 内唯一。
     */
    private String topic;

    /**
     * 原消息队列。
     */
    private int queueId;

    /**
     * 原消息在队列中的位置。
     */
    private long offset;

    /**
     * Broker 实际为本组建立新领取的次数；空轮询、续期和 FIFO 本地重试不增加。
     * 重启不归零。SDK 本地尝试不是逐次持久化，最终耗尽值另见 {@link DeadLetterRecord#deliveryAttempts}。
     * TODO:
     *  <ol>
     *  <li>生产者创建新 {@link com.xhj.mq.model.store.MessageConsumeProgress}：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → 初值 0。
     *  </li>
     *  <li>唯一运行期递增链：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → getQueueDeliveryStates
     *  → 已有 {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → setDeliveryAttempt(旧值+1)
     *  → 保存；只有实际选中要返回给消费者的记录才递增。
     *  </li>
     *  <li>旧值恢复：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.store.StoreCheckpoint#load()}
     *  → restoreConsumerProgress 包装已加载 {@link com.xhj.mq.model.store.MessageConsumeProgress}，不清零。
     *  </li>
     *  </ol>
     *  空轮询、自然到期、Ack、续期、心跳、FIFO SDK 本地业务重试均不增加；死信收尾的供死信保存/确认使用的临时领取凭据也不增加。
     */
    private int deliveryAttempt;

    /**
     * 确认结果；true 的记录恢复后不再领取。
     * TODO:
     *  <ol>
     *  <li>客户端直接确认：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 同时设置确认标记/令牌
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  <li>领取请求内的兜底确认：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → 同一 {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 同时设置两字段
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  <li>旧值恢复：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.store.StoreCheckpoint#load()}；restoreConsumerProgress 读取此值重建确认身份，不重复执行 Ack。
     *  </li>
     *  </ol>
     *  同一已确认令牌重复 Ack 直接返回，不再设置确认标记。新 {@link com.xhj.mq.model.store.MessageConsumeProgress} 默认未确认/无令牌；新 {@link com.xhj.mq.model.store.MessageConsumeProgress} 的两个创建根入口在 deliveryAttempt 属性列出。
     *  客户端监听器结束不自动进入任一链，必须由 SDK 请求抵达 Broker；管理重发不会把旧 {@link com.xhj.mq.model.store.MessageConsumeProgress} 回退为未确认。
     */
    private boolean acknowledged;

    /**
     * 仅保存已确认凭据的令牌，支持确认响应丢失后的重复确认。
     * TODO:
     *  <ol>
     *  <li>客户端直接确认：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 同时设置确认标记/令牌
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  <li>领取请求内的兜底确认：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → 同一 {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 同时设置两字段
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  <li>旧值恢复：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.store.StoreCheckpoint#load()}；restoreConsumerProgress 读取此值重建确认身份，不重复执行 Ack。
     *  </li>
     *  </ol>
     *  同一已确认令牌重复 Ack 直接返回，不再设置已确认令牌。新 {@link com.xhj.mq.model.store.MessageConsumeProgress} 默认未确认/无令牌；新 {@link com.xhj.mq.model.store.MessageConsumeProgress} 的两个创建根入口在 deliveryAttempt 属性列出。
     *  客户端监听器结束不自动进入任一链，必须由 SDK 请求抵达 Broker；管理重发不会把旧 {@link com.xhj.mq.model.store.MessageConsumeProgress} 回退为未确认。
     */
    private String acknowledgedDeliveryId;

    /**
     * 转死信已完成但可能尚未确认的记录编号。
     * TODO:
     *  <ol>
     *  <li>客户端主动关联：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → getMessageDeliveryState
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 所引用对象的 {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}=新编号
     *  → 保存。
     *  </li>
     *  <li>领取请求兜底关联：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 所引用对象的 {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}=新编号
     *  → 保存。
     *  </li>
     *  <li>旧值恢复：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.store.StoreCheckpoint#load()}
     *  → restoreConsumerProgress 校验它引用的死信记录。
     *  </li>
     *  </ol>
     *  重复保存复用已有编号，不再次 add；保存死信后仍需独立 Ack。新 {@link com.xhj.mq.model.store.MessageConsumeProgress} 默认无编号，管理重发不清除旧 {@link com.xhj.mq.model.store.MessageConsumeProgress} 的编号。
     */
    private String deadLetterId;
}
