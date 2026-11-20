package com.xhj.mq.model.store;

import lombok.Builder;
import lombok.Data;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * BrokerState
 * <p>
 * TODO:
 *  本对象运行时可引用解码后的正文，但落入 checkpoint.json 时 StoredMessage.message 被排除；消息编号与消费进度仍会保存。
 *  queues 描述每个 Topic/queueId 的消息身份和 readyOffsets；group2Deliveries 按消费组隔离确认/次数等进度。
 *  CommitLog 只有一份原消息，ConsumeQueue 只有位置索引；不能把每个消费组的进度再当成一份消息正文。
 *  磁盘正式检查点的 commitLogOffset 是恢复边界；工作对象的同名字段在发布之前可能已经被设置为本次候选值。
 *  写入顺序见 {@link com.xhj.mq.store.DefaultMessageStore#saveState}，正式发布见 {@link com.xhj.mq.store.StoreCheckpoint#flush(BrokerState)}。
 * <p>
 * TODO:
 *  统一案例完成六条发送后：queues 有 events/Q0、events/Q1、logs/Q0 三个对象，每个 messages 各 2 个消息编号，readyOffsets 各为 [0,1]。
 *  这些字段不是 ConsumeQueue 的 pos/size 索引；它们描述消息身份与候选顺序，完整正文及地址另存日志和索引。
 *  search 订阅 events，所以 group2Deliveries.search 有 M1/M3/M4/M6 四条进度；audit 订阅两个 Topic，所以有六条。
 *  六条正文、六条位置索引、十条组进度是三种不同数据，不能据此认为消息被保存了十份。
 *  领取与确认 M1 前后，commitLogOffset 都是 1453，仅 search 的那条进度变化，具体完整对象见 {@link com.xhj.mq.store.StoreCheckpoint}。
 *
 * @author XJks
 * @description 磁盘存储恢复的工作状态；Broker 在同一把锁内修改进度，检查点编码元数据时排除已存入日志的正文。
 * <p>队列只保存一份消息内容。消费进度和死信通过 Topic、queueId、offset 引用原记录。
 * 线程、网络连接、未确认领取凭据及单调时钟期限保存在运行状态中，不进入这里。
 * <p>
 * TODO:
 *  必需集合不设默认空集合；首次启动明确创建空集合，恢复时缺失字段保留 null，由 Broker 拒绝打开。
 *  引用固定，集合内容由 Broker 持锁修改。
 */
@Data
@Builder
public final class BrokerState {
    /**
     * 学习实现固定使用 123 作为检查点格式标识，不随字段调整递增；未知标识拒绝读取且不覆盖原文件。
     */
    public static final int FORMAT_VERSION = 123;

    /**
     * 文件格式版本；不支持的版本拒绝读取，不能按空库处理。
     */
    private final int formatVersion;

    /**
     * 本次元数据对应的日志全局末尾，单位是字节地址，不是消息数量。
     * TODO:
     *  <ol>
     *  <li>新目录首次提交：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；仅无正式检查点且日志为空时建立空库并保存初值 0。
     *  </li>
     *  <li>旧目录加载字段：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.store.StoreCheckpoint#load()}；从正式文件读取上次边界，不是追加新记录。
     *  </li>
     *  <li>构造恢复完成后的提交：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}（返回构造方法）
     *  → {@link com.xhj.mq.store.DefaultMessageStore#start()}（返回构造方法）
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回构造方法）
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；构造路径直接提交，不经过后台线程。
     *  </li>
     *  <li>生产者发送请求：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}（返回 SendMessageProcessor.sendMessage 后继续）
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；追加正文并补齐进度后提交。
     *  </li>
     *  <li>消费者正常领取请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；只有 messageViewList 非空时走这一提交分支。
     *  </li>
     *  <li>消费者确认请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；相同已确认令牌的重复 Ack 直接返回，不再保存。
     *  </li>
     *  <li>客户端主动转死信请求：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；只有首次建立死信记录才新增并保存，重复请求复用记录。
     *  </li>
     *  <li>领取请求内的死信保存分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；尚未保存死信且达到上限时写入。
     *  </li>
     *  <li>领取请求内的原记录确认分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；死信已保存后确认原记录，已有死信也可只补这一阶段。
     *  </li>
     *  <li>后台启动入口一（构造/重启恢复）：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}
     *  → 调度器通过 ThreadFactory 创建 {@code mq-delayed-message-release-timer-<brokerName>} 守护工作线程
     *  → {@link com.xhj.mq.broker.BrokerController#runDelayedMessageReleaseTask()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）；只在释放数 released 大于 0 时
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
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）；只在释放数 released 大于 0 时
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  </ol>
     *  所有保存分支最终在 DefaultMessageStore.saveState 设置工作字段，再由 StoreCheckpoint.flush 发布正式检查点；赋值不等于已经发布。
     *  只有新正文追加才推进数值；领取、Ack、延迟放行即使保存，数值也可以不变。调整不可见时间、心跳、只读配置查询不走保存分支。
     *  后台三条启动链共用同一个守护线程：只有调度器尚未创建且存在未到期消息才真正启动，不是每个入口都新建线程。
     *  saveState/相关方法被单元测试直接调用属于验证入口；上面枚举的是当前 Broker 生产运行链，没有把测试当成后台业务。
     */
    private long commitLogOffset;

    /**
     * 固定 Broker 名称；重新打开时必须一致。
     */
    private final String brokerName;

    /**
     * 每个 Topic 的固定定义与独立轮询位置。
     * TODO:
     *  <ol>
     *  <li>创建/恢复外层清单：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}；运行时不增减 Topic 定义。
     *  </li>
     *  <li>建立引用索引：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → Controller.topicName2State.put(同一 TopicState)。
     *  </li>
     *  <li>生产者推进成员计数：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.model.store.TopicState#nextQueueId}；只适用于非 FIFO。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → 清理工作清单和索引，不保存空 Topic 清单。
     *  </li>
     *  </ol>
     */
    private final List<TopicState> topics;

    /**
     * 用 Topic + queueId 标识队列与已放行位置；工作集含解码正文，检查点只保存记录编号等元数据。
     * TODO:
     *  <ol>
     *  <li>创建/恢复外层清单：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}；运行期不在线增加队列。
     *  </li>
     *  <li>生产者追加成员中的正文记录：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#putMessage}
     *  → {@link com.xhj.mq.model.store.MessageQueueState#messages}。
     *  </li>
     *  <li>首次可领位置变化：{@link com.xhj.mq.model.store.MessageQueueState#readyOffsets} 的属性注释逐条列出构造直达、发送直达和后台三个启动入口；它不是另一份正文。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → 清理工作队列容器，不删除已保存正文。
     *  </li>
     *  </ol>
     *  外层队列身份固定；动态变化发生在 messages/readyOffsets。领取、Ack、重试、续期不删除消息正文位置。
     */
    private final List<MessageQueueState> queues;

    /**
     * 各组明确订阅的 Topic；空队列也保留订阅定义，重启时不能悄悄改变。
     */
    private final Map<String, Set<String>> group2Topics;

    /**
     * 消费组到各消息投递状态；不同组不共享确认进度。
     * TODO:
     *  <ol>
     *  <li>新目录建立空容器：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#emptyState()}，按订阅组建立空 List。
     *  </li>
     *  <li>旧目录恢复：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.store.StoreCheckpoint#load()}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreConsumerProgress}；运行 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 直接引用读回的 {@link com.xhj.mq.model.store.MessageConsumeProgress}。
     *  </li>
     *  <li>普通新增记录：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getBrokerState()}
     *  → {@link com.xhj.mq.model.store.BrokerState#group2Deliveries BrokerState.group2Deliveries}
     *  → 对每个订阅组 {@code List<MessageConsumeProgress>} 调用 {@code add(messageConsumeProgress)}。
     *  </li>
     *  <li>领取递增同一 {@link com.xhj.mq.model.store.MessageConsumeProgress}：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → {@link com.xhj.mq.model.store.MessageConsumeProgress#deliveryAttempt MessageConsumeProgress.deliveryAttempt}。
     *  </li>
     *  <li>直接确认：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 写确认标记/令牌。
     *  </li>
     *  <li>客户端主动转死信：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}。
     *  </li>
     *  <li>领取兜底关联死信：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}。
     *  </li>
     *  <li>领取兜底确认原记录：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → 写同一 {@link com.xhj.mq.model.store.MessageConsumeProgress} 的确认标记/令牌。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → 清空本工作 Map，不把清空状态覆盖到磁盘。
     *  </li>
     *  </ol>
     *  {@link com.xhj.mq.model.store.MessageConsumeProgress} 为本组的一份 MessageConsumeProgress，{@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 引用 {@link com.xhj.mq.model.store.MessageConsumeProgress}；每个组独立。新增要显式 add，字段变化不需要复制回填。
     *  本组 List 混合多个队列，不能用 queueOffset 直接 get(offset)；六消息案例中 search[1] 是 Q1 的 M3，而 Q0/offset1 是 M4。
     *  续期只改 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 的运行字段，不改这里的 {@link com.xhj.mq.model.store.MessageConsumeProgress}；后台首次延迟放行只改 queues.readyOffsets，也不增删本 Map 的成员。
     */
    private final Map<String, List<MessageConsumeProgress>> group2Deliveries;

    /**
     * 已保存的死信诊断记录。
     * TODO:
     *  <ol>
     *  <li>客户端主动保存：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}=新编号
     *  → {@link com.xhj.mq.broker.BrokerController#getBrokerState()}
     *  → 本 List.add(DeadLetterRecord)。
     *  </li>
     *  <li>领取兜底保存：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}=新编号
     *  → 本 List.add(同一记录)。
     *  </li>
     *  <li>旧目录恢复/诊断补全：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → 核对引用；原 failure 为 null/空串时补通用说明。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → 清理工作 List。
     *  </li>
     *  </ol>
     *  保存时同一记录还加入 Controller.deadLetterId2Record；重复保存、普通 Ack 和时间经过不新增记录。
     */
    private final List<DeadLetterRecord> deadLetters;
}
