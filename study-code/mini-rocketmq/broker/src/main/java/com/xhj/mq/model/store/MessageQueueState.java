package com.xhj.mq.model.store;

import lombok.Builder;
import lombok.Data;

import java.util.List;

/**
 * MessageQueueState
 * <p>
 * TODO:
 *  messages 的运行内容与磁盘视图不同：运行时有完整 StoredMessage，checkpoint.json 只保存其 messageId，正文在 CommitLog。
 *  恢复时 {@link com.xhj.mq.store.DefaultMessageStore#load} 用检查点的编号与日志逐条核对，再补回工作集正文。
 *  readyOffsets 是候选检查顺序，不是 consumequeue/.../index.jsonl。前者可以是 [1,0]，后者仍按逻辑 offset 0、1 保存正文地址。
 *  消费者确认只修改本组进度，既不删除 messages 的原位置，也不需要重写 CommitLog 正文。
 * <p>
 * TODO:
 *  统一案例完成六条发送后，events/Q0 的 messages=[M1,M4]，events/Q1=[M3,M6]，logs/Q0=[M2,M5]；这里的 M 代号仅是阅读视图。
 *  每条队列都有逻辑下标 0、1，磁盘 messages 元素只保留完整 messageId；CqUnit 才把这些下标映射到不同的日志文件和字节位置。
 *  例如 events/Q0 的第二条 M4 是全局第四次发送，events/Q1 的第二条 M6 是第六次发送；保存位置不等于全局发送次序。
 *
 * @author XJks
 * @description 一个服务端队列的保存数据：messages 存原消息，readyOffsets 存 Broker 按先后检查的消息位置编号。
 * <p>只看同一个队列：第一条保存的消息位置为 0，第二条为 1；到期先后不修改这些编号。
 * {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
 * 先从 readyOffsets 取一个保存位置，检查当前消费组的状态；可以领取时才按同一位置读取 messages。
 * 两条都有效、单次允许两条时，[1,0] 返回 early、late；是否重启不改变这个对应关系。
 * <p>messages 与 readyOffsets 必须由文件明确提供；缺少字段不能用空列表掩盖正文或索引丢失。
 */
@Data
@Builder
public final class MessageQueueState {
    /**
     * 队列所属 Topic；queueId 只在一个 Topic 内唯一。
     */
    private final String topic;

    /**
     * 当前 Topic 内的队列编号。
     */
    private final int queueId;

    /**
     * 按追加顺序保留的原消息。
     * TODO:
     *  <ol>
     *  <li>新目录创建空列表：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#emptyState()}。
     *  </li>
     *  <li>旧目录恢复正文：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → 校验检查点编号/CommitLog
     *  → set(offset,解码的 StoredMessage)。
     *  </li>
     *  <li>生产者新增：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#putMessage}
     *  → 本队列 List.add。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → 释放包含本列表的工作队列容器；不是删除磁盘正文。
     *  </li>
     *  </ol>
     *  正常领取、确认、普通失败、续期、后台放行不增删正文记录。
     */
    private final List<StoredMessage> messages;

    /**
     * Broker 首次允许消费者领取某条消息时，把该消息在 messages 中的保存位置记进这里；不存正文。
     * 普通与 FIFO 消息保存后记入，延迟消息等到指定时间后记入。
     * <p>例如先保存二十秒消息 late，位置为 0；后保存十秒消息 early，位置为 1。
     * 十秒到期后是 [1]，Broker 用其中的数字 1 找到 messages 的第二条记录 early。
     * 二十秒到期后是 [1, 0]，Broker 先检查 early，再检查 late；正文数组没有交换位置。
     * 若本组直到二十秒后才首次领取，两条都未确认且未被占用，单次允许两条，则响应顺序是 early、late。
     * 响应携带的保存位置仍是 1、0；两条都 Ack 后本列表仍是 [1,0]，但本组再次领取会得到空列表。
     * {@link #messages} 保存正文，本字段只引用位置；是否返回由消费组进度决定。
     * <p>这里记录 Broker 检查候选消息的先后，不是某个消费者的个人领取或业务完成顺序。
     * 已确认、被同组其他消费者占用等记录会被 receive 跳过；领取和 Ack 都不从本列表删除位置。
     * 重启保留列表已有顺序，不能为了对应保存顺序又改排成 [0, 1]。
     * TODO:
     *  <ol>
     *  <li>构造创建/读回列表：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}；新目录在 emptyState 创建空列表，旧目录从正式检查点读回已有顺序。
     *  </li>
     *  <li>生产者发送直接放行：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#makeAvailableAt}；普通/FIFO 或首次时间已到的消息立即 add(offset)，随后由发送请求保存。
     *  </li>
     *  <li>构造恢复阶段直接检查：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}（返回构造方法）
     *  → {@link com.xhj.mq.store.DefaultMessageStore#start()}（返回构造方法）
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}
     *  → add(已到期原 offset)
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；没有切换到后台线程。
     *  </li>
     *  <li>后台启动入口一（构造/重启恢复）：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}
     *  → 调度器通过 ThreadFactory 创建 {@code mq-delayed-message-release-timer-<brokerName>} 守护工作线程
     *  → {@link com.xhj.mq.broker.BrokerController#runDelayedMessageReleaseTask()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）
     *  → add(本次到期原 offset)，released 大于 0 时
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  <li>后台启动入口二（生产者发送，启动检查发生在 appendMessage 内）：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}
     *  → 调度器通过 ThreadFactory 创建 {@code mq-delayed-message-release-timer-<brokerName>} 守护工作线程
     *  → {@link com.xhj.mq.broker.BrokerController#runDelayedMessageReleaseTask()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）
     *  → add(本次到期原 offset)，released 大于 0 时
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  </ol>
     *  后台三条链只有启动检查满足“尚无调度器且有未到期消息”才创建工作线程；其周期来自 scheduleWithFixedDelay。
     *  Receive、Ack、普通失败和续期不删除本清单；首次放行不是消息领取后的租期到期。关闭释放工作容器，不保存空清单。
     */
    private final List<Integer> readyOffsets;
}
