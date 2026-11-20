package com.xhj.mq.broker;

import com.xhj.mq.broker.consumer.QueueLevelConsumerManager;
import com.xhj.mq.broker.processor.AckMessageProcessor;
import com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor;
import com.xhj.mq.broker.processor.ClientManageProcessor;
import com.xhj.mq.broker.processor.PopMessageProcessor;
import com.xhj.mq.broker.processor.SendMessageProcessor;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.consumer.ConsumerGroupState;
import com.xhj.mq.model.consumer.ConsumerRegistration;
import com.xhj.mq.model.consumer.MessageDeliveryState;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.model.store.BrokerState;
import com.xhj.mq.model.store.DeadLetterRecord;
import com.xhj.mq.model.store.MessageConsumeProgress;
import com.xhj.mq.model.store.StoredMessage;
import com.xhj.mq.model.store.TopicState;
import com.xhj.mq.proxy.common.ProxyException;
import com.xhj.mq.proxy.common.ProxyExceptionCode;
import com.xhj.mq.store.MessageStore;

import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * BrokerController
 * <p>
 * TODO:
 *  阅读动态状态先分三种时机：构造/恢复建立容器与引用，RPC 或到期任务修改成员，保存检查点才提交持久进度。
 *  持久进度容器的声明类型为 {@code Map<String, List<MessageConsumeProgress>>}，字段是 {@link com.xhj.mq.model.store.BrokerState#group2Deliveries BrokerState.group2Deliveries}。
 *  运行索引的声明类型为 {@code Map<String, ConsumerGroupState>}，字段是 {@link #group2State}；组内再通过 {@code Map<MessageQueue, List<MessageDeliveryState>>} 按队列找运行状态列表。
 *  同一消费组的 {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 引用 {@link com.xhj.mq.model.store.MessageConsumeProgress} 对象，该对象同时保存在 {@link com.xhj.mq.model.store.BrokerState#group2Deliveries BrokerState.group2Deliveries} 的本组列表中；不同组的进度对象独立。
 *  入口组织是 GrpcMessagingApplication → DefaultGrpcMessagingActivity → 具体 Activity → 本 Broker 的 Processor。
 *  Activity 与 Processor 持有同一个 BrokerController；Getter 返回本实例已有对象，不会再次 load、复制或创建一个新状态。
 *  先看 {@link #group2State}、{@link #brokerState}、{@link com.xhj.mq.broker.consumer.QueueLevelConsumerManager#group2QueueBatchMap} 的属性注释，再沿其中的请求链点击实际修改方法。
 *  生产者负责发送；消费者的业务监听器在客户端运行。业务结束本身不会修改 Broker，SDK 发出 Ack/失败上报/死信请求后才会进入对应服务端链。
 *  运行期状态操作持有同一 Controller 监视器；构造恢复在对象发布前独占。下方链路描述的是对象访问顺序，不意味着另起线程。
 *
 * @author XJks
 * @description 保存消息并管理投递、确认、超时重投和死信；管理多个 Topic，各 Topic 独立配置类型与队列，多个消费者组各自记录进度。
 * <p>{@link BrokerConfig#topics} 提供多个 {@link TopicConfig}；每个 Topic 各有一组 {@link MessageQueue}。
 * {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)} 按消息的 Topic 选择队列；{@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int, long)}
 * 按队列所属 Topic 选择消费规则。同一 Broker 只使用一个 {@link MessageStore}，不同 Topic 不共用队列身份。
 * <p>路由使用 RocketMQ Proxy SendMessageActivity 的分组选择公式；普通消息轮询。 投递对照 PopMessageProcessor，普通重投对照
 * PopReviveService；本例将 Proxy 的次数检查、转死信请求和 Broker 保存合并在服务端处理，见
 * {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int, long)} 与 {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue(String, ReceiptHandle, int, String)}。
 * JSON 磁盘编码与可控时钟使用本模块的精简实现。
 * <p>保存链路：{@link MessageStore#load(BrokerConfig)} 取得 {@link BrokerState}，
 * {@link #restoreBrokerState(BrokerState)} 校验并将运行状态关联到其中的进度记录。
 * {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage(Message)} 追加消息与各组进度，{@link #saveBrokerState()} 调用
 * {@link MessageStore#save()} 强制保存日志和队列索引，再保存不含正文的元数据检查点。
 * <p>所有状态变化共用当前 Broker 实例的监视器锁，即 synchronized(this)。不同 RPC 请求线程、
 * 到期扫描线程访问的是同一份消息与组进度；锁保护“检查当前状态 → 修改 → 保存”的整体操作，
 * 不是只保护某一次 Map.put。方法退出自动释放锁，正常返回和异常退出都一样；锁内不运行应用监听器。
 * <p>本类装配各 Processor 并管理共享状态、观测与生命周期；RPC 对应操作由各 Processor 执行。
 * public 不等于无锁，private 不等于自己加锁：内部状态辅助由已持锁的入口调用；构造恢复在对象尚未发布时独占访问。
 * getConfig/getTopicConfig/getMessageQueues/getConsumerGroups 只读固定配置与路由，无需该锁；
 * 访问消费进度的查询仍需加锁。PopMessageProcessor 的三参数 receiveMessage 只委托四参数核心入口。
 * <p>恢复或首次保存未到期消息时启动 Broker 定时线程，到期放行不依赖消费者在线。
 */
@Slf4j
public class BrokerController implements AutoCloseable {
    // ==================== 常量 ====================

    /**
     * 延迟消息放行任务的检查周期；不是每条消息的等待时长，也不承诺精确的业务执行时间。
     */
    private static final long DELAYED_MESSAGE_RELEASE_CHECK_INTERVAL_MILLIS = 10;

    /**
     * 转死信时只说明 Broker 已知事实；消费者未上报原因时，不伪造远端监听器异常。
     */
    public static final String UNREPORTED_FAILURE_DESCRIPTION = "Broker 未收到成功确认，且未取得业务失败原因";

    // ==================== 基础依赖 ====================

    /**
     * 固定配置，运行中不改变队列数量或消费模式。
     */
    private final BrokerConfig brokerConfig;

    /**
     * 消息正文与发送位置只交给选定的存储实现；不同时创建内存和磁盘两套存储。
     */
    private final MessageStore messageStore;

    /**
     * Unix 毫秒时钟，用于解释客户端传来的首次投递时间，不用于消费凭据期限。
     */
    private final LongSupplier millisTimeSupplier;

    /**
     * 单调纳秒时钟；测试可注入 AtomicLong，避免睡眠猜测过期。
     */
    private final LongSupplier nanoTimeSupplier;

    // ==================== 固定配置与路由索引 ====================

    /**
     * 固定顺序的队列身份。
     */
    private final List<MessageQueue> messageQueueList;

    /**
     * 按 Topic 查配置；发送校验、领取策略和恢复校验都使用这一层关系。
     */
    private final Map<String, TopicConfig> topicName2TopicConfig = new LinkedHashMap<>();

    /**
     * 各 Topic 的本地队列；队列身份仍包含 Broker、Topic 和 queueId。
     */
    private final Map<String, List<MessageQueue>> topicName2QueueList = new LinkedHashMap<>();

    // ==================== 持久化工作状态与运行索引 ====================

    /**
     * 唯一持久化工作状态，保存时不再逐条复制。
     * TODO:
     *  <ol>
     *  <li>引用赋值：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}，只在构造中接住同一个工作对象；正常请求不重载或替换本字段。
     *  </li>
     *  <li>生产者新增成员：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → queues/messages 与 group2Deliveries 追加记录，再 {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  <li>正常领取修改已有进度：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 所引用对象的 {@link com.xhj.mq.model.store.MessageConsumeProgress#deliveryAttempt MessageConsumeProgress.deliveryAttempt}，再保存。
     *  </li>
     *  <li>客户端直接确认：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 确认标记/令牌，再保存。
     *  </li>
     *  <li>客户端直接转死信：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}、deadLetters List 及编号索引，再保存。
     *  </li>
     *  <li>领取内兜底保存死信：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}、deadLetters，再保存。
     *  </li>
     *  <li>领取内兜底确认原记录：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.model.store.MessageConsumeProgress} 确认标记/令牌，再保存。
     *  </li>
     *  <li>后台启动入口一（构造/重启恢复）：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}
     *  → 调度器通过 ThreadFactory 创建 {@code mq-delayed-message-release-timer-<brokerName>} 守护工作线程
     *  → {@link com.xhj.mq.broker.BrokerController#runDelayedMessageReleaseTask()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）
     *  → 修改 queues.readyOffsets；有放行变化才保存。
     *  </li>
     *  <li>后台启动入口二（生产者发送，启动检查发生在 appendMessage 内）：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}
     *  → 调度器通过 ThreadFactory 创建 {@code mq-delayed-message-release-timer-<brokerName>} 守护工作线程
     *  → {@link com.xhj.mq.broker.BrokerController#runDelayedMessageReleaseTask()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）
     *  → 修改 queues.readyOffsets；有放行变化才保存。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → 清理本工作对象的容器，不把清空结果保存为磁盘空库。
     *  </li>
     *  </ol>
     *  成员可变但根引用固定；具体字段各自的完整入口清单可以继续从 BrokerState 属性旁进入。
     */
    private final BrokerState brokerState;

    /**
     * 按 Topic 名称索引同一份已保存的主题状态；轮询位置不保留第二份副本。
     * TODO:
     *  <ol>
     *  <li>构造恢复：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → put(已加载的同一个 TopicState)。
     *  </li>
     *  <li>生产者推进值成员：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getTopicName2State()}
     *  → {@link com.xhj.mq.model.store.TopicState#nextQueueId}；仅非 FIFO。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → clear 本索引。
     *  </li>
     *  </ol>
     *  正常请求不增删 Topic 键；领取、确认、续期、后台放行不推进轮询位置。
     */
    private final Map<String, TopicState> topicName2State = new LinkedHashMap<>();

    /**
     * 各消费者组分别保存投递状态；正文只在 messageStore 保存一份。
     * TODO:
     *  <ol>
     *  <li>构造建索引骨架：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.model.consumer.ConsumerGroupState#ConsumerGroupState(java.util.List)}，按配置先建立组键/队列键/空 List，此时尚未 load 磁盘。
     *  </li>
     *  <li>构造恢复成员：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreConsumerProgress}
     *  → 对已加载 {@link com.xhj.mq.model.store.MessageConsumeProgress} 建 {@link com.xhj.mq.model.consumer.MessageDeliveryState}（{@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 引用同一 {@link com.xhj.mq.model.store.MessageConsumeProgress} 对象），加入组内对应队列 List。
     *  </li>
     *  <li>生产者追加成员：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getGroup2State()}
     *  → {@link com.xhj.mq.model.consumer.ConsumerGroupState#queue2DeliveryStateList}
     *  → Q 的 {@code List<MessageDeliveryState>} 追加 {@code new MessageDeliveryState(messageConsumeProgress)}。
     *  </li>
     *  <li>正常领取修改已有成员：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → List[offset]，修改 {@link com.xhj.mq.model.consumer.MessageDeliveryState#handle MessageDeliveryState.handle} 与 {@link com.xhj.mq.model.consumer.MessageDeliveryState#availableAt MessageDeliveryState.availableAt} 与 {@link com.xhj.mq.model.store.MessageConsumeProgress#deliveryAttempt MessageConsumeProgress.deliveryAttempt}，不 add。
     *  </li>
     *  <li>客户端直接确认：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 只改确认标记与令牌。
     *  </li>
     *  <li>续期请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → 只替换 {@link com.xhj.mq.model.consumer.MessageDeliveryState#handle MessageDeliveryState.handle} 与 {@link com.xhj.mq.model.consumer.MessageDeliveryState#availableAt MessageDeliveryState.availableAt}。
     *  </li>
     *  <li>客户端直接转死信：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 关联 {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}。
     *  </li>
     *  <li>领取内兜底：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → 设置 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 的供死信保存/确认使用的临时领取凭据；再调用 forwardMessageToDeadLetterQueue/ackMessage 修改同一 {@link com.xhj.mq.model.store.MessageConsumeProgress}，失败还可写 lastRequestFailure。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → 清空各队列 List，当前实现保留外层组键/队列键。
     *  </li>
     *  </ol>
     *  这里只列实际影响本索引或其成员的入口；心跳与注销不创建/删除组，也不更新消息状态。
     *  发送时显式向持久 List 加 {@link com.xhj.mq.model.store.MessageConsumeProgress}、向运行 List 加 {@link com.xhj.mq.model.consumer.MessageDeliveryState}（{@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 引用同一 {@link com.xhj.mq.model.store.MessageConsumeProgress} 对象）；同一组两条引用路径共享 {@link com.xhj.mq.model.store.MessageConsumeProgress}，不同组不共享 {@link com.xhj.mq.model.store.MessageConsumeProgress}。
     *  返回零条消息也可能已执行领取兜底，不能根据响应条数猜测本次没有写入。
     */
    private final Map<String, ConsumerGroupState> group2State = new LinkedHashMap<>();

    /**
     * Broker 内部按消费组和队列隔离 FIFO 批次，模型不持有执行组件。
     * TODO:
     *  <ol>
     *  <li>构造：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → 创建 {@link com.xhj.mq.broker.consumer.QueueLevelConsumerManager}，内部批次 Map 为空，不从 BrokerState 恢复。
     *  </li>
     *  <li>唯一正常更新请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueLevelConsumerManager()}
     *  → {@link com.xhj.mq.broker.consumer.QueueLevelConsumerManager#update}；仅 FIFO 且本轮 batchOffsetList 非空。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → {@link com.xhj.mq.broker.consumer.QueueLevelConsumerManager#clear()}。
     *  </li>
     *  </ol>
     *  Ack、续期和时间经过不直接更改批次 Map；后续 FIFO 领取中的 checkBlock 回查逐条状态。
     */
    private final QueueLevelConsumerManager queueLevelConsumerManager =
            new QueueLevelConsumerManager();

    /**
     * 死信记录按生成顺序保留。
     * TODO:
     *  <ol>
     *  <li>旧目录恢复建索引：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → 把 deadLetters 的同一元素放入本 Map。
     *  </li>
     *  <li>客户端主动新增：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId} 关联编号、BrokerState.deadLetters.{@code add(deadLetterRecord)}、本 Map.{@code put(deadLetterId, deadLetterRecord)}，再保存。
     *  </li>
     *  <li>领取请求兜底新增：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → 同样向 List/Map 放入 {@link com.xhj.mq.model.store.DeadLetterRecord}，再保存。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → clear 本索引。
     *  </li>
     *  </ol>
     *  重复保存、只读查询与后台首次放行不新增死信；恢复可对缺少诊断的 {@link com.xhj.mq.model.store.DeadLetterRecord#failure DeadLetterRecord.failure} 补入通用说明。
     */
    private final Map<String, DeadLetterRecord> deadLetterId2Record = new LinkedHashMap<>();

    // ==================== 后台线程、心跳登记与生命周期状态 ====================

    /**
     * Broker 的延迟消息放行定时器，与请求线程和客户端消费线程独立；按需启动、关闭时终止。
     * <p>实际是单线程 ScheduledExecutorService，周期执行 {@link #runDelayedMessageReleaseTask()}，不为每条消息建线程。
     * TODO:
     *  <ol>
     *  <li>后台启动入口一（构造/重启恢复）：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}；仅字段为 null 且 MessageStore.hasScheduledMessages 为 true 时才创建并提交周期任务。
     *  </li>
     *  <li>后台启动入口二（生产者发送，启动检查发生在 appendMessage 内）：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}；仅字段为 null 且 MessageStore.hasScheduledMessages 为 true 时才创建并提交周期任务。
     *  </li>
     *  <li>工作线程执行：调度器通过 ThreadFactory 创建 {@code mq-delayed-message-release-timer-<brokerName>} 守护工作线程
     *  → {@link com.xhj.mq.broker.BrokerController#runDelayedMessageReleaseTask()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）
     *  → 若 released 大于 0 则 {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}；没有新放行位置时不保存。
     *  </li>
     *  <li>正常关闭：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → delayedMessageReleaseTimer.shutdownNow；停止执行，不把字段自动置 null。
     *  </li>
     *  <li>保存失败停止：{@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState} 中的 saveBrokerState.finally
     *  → MessageStore.hasFailure 为 true 时 shutdownNow。
     *  </li>
     *  </ol>
     *  scheduleWithFixedDelay 的初始延迟与每次完成后的间隔都是 DELAYED_MESSAGE_RELEASE_CHECK_INTERVAL_MILLIS（当前 10ms），不是按固定时刻准点执行。
     *  任务只放行首次延迟，不扫描消费次数或主动入死信。任务若抛出未捕获异常，该周期任务不再继续调度。
     */
    private ScheduledExecutorService delayedMessageReleaseTimer;

    /**
     * 消费者登记只记录存活情况，不独占队列；领取权由每条消息的有效凭据决定。
     * TODO:
     *  <ol>
     *  <li>实例登记/刷新请求：{@link com.xhj.mq.proxy.grpc.v2.client.ClientActivity#heartbeat}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#heartBeat}
     *  → {@link com.xhj.mq.broker.BrokerController#getClientId2Registration()}
     *  → put(新的 ConsumerRegistration)，替换同一 clientId 的旧值。
     *  </li>
     *  <li>实例注销请求：{@link com.xhj.mq.proxy.grpc.v2.client.ClientActivity#notifyClientTermination}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#unregisterClient}
     *  → remove(clientId)。
     *  </li>
     *  <li>心跳内过期清理：{@link com.xhj.mq.proxy.grpc.v2.client.ClientActivity#heartbeat}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#heartBeat}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#removeExpiredConsumers()}
     *  → removeIf(期限已到)。
     *  </li>
     *  <li>观察 API 内过期清理：{@link com.xhj.mq.broker.BrokerController#getRegisteredConsumerCount(String)}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#removeExpiredConsumers()}
     *  → removeIf；这不是 RPC 或后台线程。
     *  </li>
     *  <li>关闭 API 内过期清理：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#removeExpiredConsumers()}
     *  → removeIf；仍有活跃登记且存储健康时拒绝关闭。
     *  </li>
     *  </ol>
     *  构造为空、不入检查点；没有独立的过期清理定时器，时间经过本身不删除项。登记不改变 group2State、消息进度或 FIFO 批次。
     */
    private final Map<String, ConsumerRegistration> clientId2Registration = new HashMap<>();

    /**
     * 关闭后不能再使用消息 API。
     */
    private boolean closed;

    // ==================== 构造方法（发布前独占初始化） ====================

    /**
     * 使用系统时钟；磁盘策略在构造时恢复数据，必要时启动延迟投递线程。
     */
    public BrokerController(BrokerConfig brokerConfig) {
        this(brokerConfig, System::nanoTime);
    }

    /**
     * 注入单调时钟；推进后由 SDK 的维护周期唤醒接收线程，重新发送领取请求。
     */
    public BrokerController(BrokerConfig brokerConfig, LongSupplier nanoTimeSupplier) {
        this(brokerConfig, nanoTimeSupplier, System::currentTimeMillis);
    }

    /**
     * 分别注入两种时钟：毫秒时间决定首次投递，单调纳秒时间决定领取后的期限。
     * 测试推进毫秒时钟后可执行 {@link #runDelayedMessageReleaseTask()}，不用等待十秒。
     */
    public BrokerController(
            BrokerConfig brokerConfig,
            LongSupplier nanoTimeSupplier,
            LongSupplier millisTimeSupplier) {
        // 1. 校验 Broker 配置与两种时钟，取得配置中的磁盘存储。
        this.millisTimeSupplier = Objects.requireNonNull(millisTimeSupplier, "milliClock");
        this.brokerConfig = Objects.requireNonNull(brokerConfig, "config");
        this.nanoTimeSupplier = Objects.requireNonNull(nanoTimeSupplier, "nanoClock");
        if (brokerConfig.getBrokerName() == null
                || brokerConfig.getBrokerName().isBlank()
                || brokerConfig.getMaxConsumers() <= 0
                || brokerConfig.getTopics().isEmpty()
                || brokerConfig.getCapacity() <= 0
                || brokerConfig.getMaxMessageBytes() <= 0
                || brokerConfig.getMaxStoredBytes() < brokerConfig.getMaxMessageBytes()
                || brokerConfig.getDeadLetterCapacity() <= 0
                || brokerConfig.getMaxAttempts() <= 0) {
            throw new IllegalArgumentException("主题、组、队列、次数和容量配置不合法");
        }
        messageStore = Objects.requireNonNull(brokerConfig.getMessageStore(), "messageStore");
        positiveNanos(brokerConfig.getInvisibleDuration());
        positiveNanos(brokerConfig.getRetryDelay());

        // 2. 按 Topic 创建队列身份；每个消费者组分别记录各队列的消费进度。
        List<MessageQueue> queueList = new ArrayList<>();
        for (TopicConfig topicConfig : brokerConfig.getTopics()) {
            if (topicConfig == null
                    || topicConfig.getTopicName() == null
                    || topicConfig.getTopicName().isBlank()
                    || topicConfig.getMessageType() == null
                    || topicConfig.getQueueCount() <= 0
                    || topicName2TopicConfig.putIfAbsent(topicConfig.getTopicName(), topicConfig)
                            != null) {
                throw new IllegalArgumentException("Topic 名称不能重复，消息类型与队列数量必须有效");
            }
            List<MessageQueue> topicQueueList = new ArrayList<>();
            for (int queueId = 0; queueId < topicConfig.getQueueCount(); queueId++) {
                topicQueueList.add(
                        new MessageQueue(
                                brokerConfig.getBrokerName(), topicConfig.getTopicName(), queueId));
            }
            topicName2QueueList.put(topicConfig.getTopicName(), List.copyOf(topicQueueList));
            queueList.addAll(topicQueueList);
        }
        messageQueueList = List.copyOf(queueList);
        // TODO:组的订阅关系决定它有哪些队列状态；未订阅的 Topic 不占用该组的消费进度。
        for (SubscriptionGroupConfig subscriptionGroupConfig : brokerConfig.getConsumerGroups()) {
            if (subscriptionGroupConfig == null
                    || subscriptionGroupConfig.getGroupName() == null
                    || subscriptionGroupConfig.getGroupName().isBlank()
                    || subscriptionGroupConfig.getTopics().isEmpty()
                    || group2State.containsKey(subscriptionGroupConfig.getGroupName())) {
                throw new IllegalArgumentException("消费组名称不能为空或重复，且必须明确订阅 Topic");
            }
            List<MessageQueue> subscribedQueueList = new ArrayList<>();
            for (String topic : subscriptionGroupConfig.getTopics()) {
                subscribedQueueList.addAll(getMessageQueues(topic));
            }
            group2State.put(
                    subscriptionGroupConfig.getGroupName(),
                    new ConsumerGroupState(subscribedQueueList));
        }

        // 3. 打开存储并恢复已有状态，再启动延迟消息的到期检查。
        // TODO:3.1 load 取得目录锁、校验已提交日志并重建索引，但此时不能截断正文；Broker 仍要校验恢复配置。
        brokerState = messageStore.load(brokerConfig);
        try {
            // 3.2 先确认恢复出的节点、Topic、订阅及各组进度确实匹配当前 Broker。
            restoreBrokerState(brokerState);
            // TODO:3.3 前一步成功后才允许 start 截断未提交正文尾部；反过来会让配置校验失败也破坏原日志。
            messageStore.start();
            messageStore.releaseDueMessages(millisTimeSupplier.getAsLong());
            saveBrokerState();
            startDelayedMessageReleaseTimerIfNeeded();
        } catch (RuntimeException runtimeException) {
            try {
                messageStore.close();
            } catch (RuntimeException closeRuntimeException) {
                runtimeException.addSuppressed(closeRuntimeException);
            }
            throw runtimeException;
        }
    }

    // ==================== RPC 操作：配置查询 ====================

    /**
     * 不可变配置。
     */
    public BrokerConfig getConfig() {
        return brokerConfig;
    }

    /**
     * 按名称找到 Topic 配置；未知 Topic 直接拒绝，不自动创建默认普通 Topic。
     */
    public TopicConfig getTopicConfig(String topicName) {
        TopicConfig topicConfig = topicName2TopicConfig.get(topicName);
        if (topicConfig == null) {
            throw new IllegalArgumentException("Topic 不存在：" + topicName);
        }
        return topicConfig;
    }

    /**
     * 固定队列列表。
     */
    public List<MessageQueue> getMessageQueues() {
        return messageQueueList;
    }

    /**
     * 只返回目标 Topic 在本 Broker 上的队列，不混入其他 Topic 的同号队列。
     */
    public List<MessageQueue> getMessageQueues(String topicName) {
        getTopicConfig(topicName);
        return topicName2QueueList.get(topicName);
    }

    /**
     * 只返回订阅了目标 Topic 的组；生产者查询无订阅 Topic 时得到空集合。
     */
    public Set<String> getConsumerGroups(String topic) {
        getTopicConfig(topic);
        Set<String> groupNameSet = new HashSet<>();
        for (SubscriptionGroupConfig subscriptionGroupConfig : brokerConfig.getConsumerGroups()) {
            if (subscriptionGroupConfig.getTopics().contains(topic)) {
                groupNameSet.add(subscriptionGroupConfig.getGroupName());
            }
        }
        return Set.copyOf(groupNameSet);
    }

    // ==================== 状态观测与确认等待（持锁） ====================

    /**
     * 保留记录数，包括已确认消息。
     */
    public synchronized int getStoredMessageCount() {
        checkBrokerAvailable();
        return messageStore.getStoredMessageCount();
    }

    /**
     * 只统计该组订阅且尚未确认的记录，各组进度独立。
     */
    public synchronized int getUnacknowledgedMessageCount(String group) {
        checkConsumerGroup(group);
        int count = 0;
        for (List<MessageDeliveryState> deliveryStateList :
                group2State.get(group).getQueue2DeliveryStateList().values()) {
            for (MessageDeliveryState messageDeliveryState : deliveryStateList) {
                MessageConsumeProgress messageConsumeProgress = messageDeliveryState.getProgress();
                if (!messageConsumeProgress.isAcknowledged()) {
                    count++;
                }
            }
        }
        return count;
    }

    /**
     * 统计指定组当前仍有效的投递，不混入其他组。
     */
    public synchronized int getInFlightMessageCount(String group) {
        checkConsumerGroup(group);
        int count = 0;
        for (List<MessageDeliveryState> deliveryStateList :
                group2State.get(group).getQueue2DeliveryStateList().values()) {
            for (MessageDeliveryState messageDeliveryState : deliveryStateList) {
                if (isDeliveryActive(messageDeliveryState, nanoTime())) {
                    count++;
                }
            }
        }
        return count;
    }

    /**
     * 同一发送回执可在各组有不同的确认结果。
     */
    public synchronized boolean isAcknowledged(String group, SendReceipt receipt) {
        readStoredMessage(receipt);
        List<MessageDeliveryState> deliveryStateList =
                getQueueDeliveryStates(group, receipt.getMessageQueue());
        MessageDeliveryState messageDeliveryState =
                deliveryStateList.get((int) receipt.getOffset());
        MessageConsumeProgress messageConsumeProgress = messageDeliveryState.getProgress();
        return messageConsumeProgress.isAcknowledged();
    }

    /**
     * 按发送回执读取不可变正文，不依赖任何消费组；各组的确认状态不影响正文读取。
     */
    public synchronized Message readStoredMessage(SendReceipt receipt) {
        Objects.requireNonNull(receipt, "receipt");
        checkBrokerAvailable();
        if (!getMessageQueues(receipt.getMessageQueue().getTopic())
                .contains(receipt.getMessageQueue())) {
            throw new IllegalArgumentException("发送回执的队列不属于该 Broker");
        }
        StoredMessage storedMessage =
                messageStore.getMessage(receipt.getMessageQueue(), receipt.getOffset());
        if (!storedMessage.getMessageId().equals(receipt.getMessageId())) {
            throw new IllegalArgumentException("发送回执不属于该 Broker");
        }
        return storedMessage.getMessage();
    }

    /**
     * 等待指定组确认；另一个组的确认只唤醒检查，不满足条件。
     */
    public synchronized boolean awaitAcknowledged(
            String group, SendReceipt receipt, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + positiveNanos(timeout);
        while (!isAcknowledged(group, receipt)) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return false;
            }
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
        }
        return true;
    }

    /**
     * 查询仍有心跳的实例数量，便于观察同组竞争与客户端退出。
     */
    public synchronized int getRegisteredConsumerCount(String group) {
        checkConsumerGroup(group);
        getClientManageProcessor().removeExpiredConsumers();
        return (int)
                clientId2Registration.values().stream()
                        .filter(registration -> registration.getGroup().equals(group))
                        .count();
    }

    // ==================== 生命周期（同步关闭） ====================

    /**
     * 必须先关闭客户端；关闭释放内存和文件锁，磁盘策略保留已保存的保存状态。
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        getClientManageProcessor().removeExpiredConsumers();
        if (!messageStore.hasFailure() && !clientId2Registration.isEmpty()) {
            throw new IllegalStateException("请先关闭消费者");
        }
        closed = true;
        if (delayedMessageReleaseTimer != null) {
            delayedMessageReleaseTimer.shutdownNow();
        }
        for (ConsumerGroupState groupState : group2State.values()) {
            for (List<MessageDeliveryState> deliveryStateList :
                    groupState.getQueue2DeliveryStateList().values()) {
                deliveryStateList.clear();
            }
        }
        // 关闭后释放工作状态，避免调用方保留已关闭 Broker 时仍占用全部消息正文。
        brokerState.getQueues().clear();
        brokerState.getGroup2Deliveries().clear();
        brokerState.getDeadLetters().clear();
        brokerState.getTopics().clear();
        brokerState.getGroup2Topics().clear();
        topicName2State.clear();
        queueLevelConsumerManager.clear();
        deadLetterId2Record.clear();
        notifyAll();

        messageStore.close();
    }

    // ==================== RPC 输入辅助：不透明凭据解析（同步读取） ====================

    /**
     * 按不透明凭据找到本组投递。客户端不解析凭据，也不提供可任意拼接的存储位置。
     * <p>这里只找身份；是否过期、是否允许确认由 {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}、{@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration} 等操作继续校验。
     * 已确认的最后一个凭据仍可找到，保证重复 Ack 的幂等性。
     */
    public synchronized ReceiptHandle findReceiptHandle(String group, String token) {
        checkConsumerGroup(group);
        if (token == null || token.isBlank()) {
            throw new ProxyException(
                    ProxyExceptionCode.INVALID_RECEIPT_HANDLE, "投递凭据已过期、被替换或不属于当前消息");
        }
        for (List<MessageDeliveryState> deliveryStateList :
                group2State.get(group).getQueue2DeliveryStateList().values()) {
            for (MessageDeliveryState messageDeliveryState : deliveryStateList) {
                if (messageDeliveryState.getHandle() != null
                        && token.equals(messageDeliveryState.getHandle().getDeliveryId())) {
                    return messageDeliveryState.getHandle();
                }
            }
        }
        throw new ProxyException(ProxyExceptionCode.INVALID_RECEIPT_HANDLE, "投递凭据已过期、被替换或不属于当前消息");
    }

    // ==================== 内部辅助：消息追加与延迟消息放行 ====================

    /**
     * 有尚未到期的消息时，启动 {@link #delayedMessageReleaseTimer} 并安排周期性的单次放行任务。
     * <p>资源属于当前 Broker；不是为每条消息创建定时器，也不改变原消息的首次可领时间。
     * TODO:
     *  <ol>
     *  <li>后台启动入口一（构造/重启恢复）：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}。
     *  </li>
     *  <li>后台启动入口二（生产者发送，启动检查发生在 appendMessage 内）：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}。
     *  </li>
     *  <li>实际创建与提交：调度器为空且仍有首次时间未到消息
     *  → {@link java.util.concurrent.Executors#newSingleThreadScheduledExecutor(java.util.concurrent.ThreadFactory)}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}，提交 this::runDelayedMessageReleaseTask。
     *  </li>
     *  <li>线程实际任务：调度器通过 ThreadFactory 创建 {@code mq-delayed-message-release-timer-<brokerName>} 守护工作线程
     *  → {@link com.xhj.mq.broker.BrokerController#runDelayedMessageReleaseTask()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）
     *  → 有新位置放行才 {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  </ol>
     *  同一 Broker 最多持有一个该调度器；发送/管理重发总会经过启动检查，但不代表每次都会创建线程。
     *  appendMessage 调用本方法时仍持有 Broker 锁；调度器任务进入 synchronized 的 runDelayedMessageReleaseTask 需等该锁释放，不能提前读到半完成追加。
     */
    public void startDelayedMessageReleaseTimerIfNeeded() {
        if (delayedMessageReleaseTimer == null && messageStore.hasScheduledMessages()) {
            delayedMessageReleaseTimer =
                    Executors.newSingleThreadScheduledExecutor(
                            task -> {
                                Thread thread =
                                        new Thread(
                                                task,
                                                "mq-delayed-message-release-timer-"
                                                        + brokerConfig.getBrokerName());
                                thread.setDaemon(true);
                                return thread;
                            });
            delayedMessageReleaseTimer.scheduleWithFixedDelay(
                    this::runDelayedMessageReleaseTask,
                    DELAYED_MESSAGE_RELEASE_CHECK_INTERVAL_MILLIS,
                    DELAYED_MESSAGE_RELEASE_CHECK_INTERVAL_MILLIS,
                    TimeUnit.MILLISECONDS);
        }
    }

    /**
     * 执行一次延迟消息放行检查；由 {@link #delayedMessageReleaseTimer} 周期调用，测试也可推进时钟后手动调用。
     * <p>任务本身没有长期循环；到期后只登记 readyOffsets 并保存，不向消费者直接发送消息。
     * <p>与发送、领取共用 Broker 锁，避免到期放行与消费同时修改列表。
     * {@link MessageStore#releaseDueMessages(long)} 只把原 offset 加入 readyOffsets，不复制正文；
     * 本方法随后通过 {@link #saveBrokerState()} 保存变化；SDK 后续轮询才会领取，不在此向客户端推送通知。
     * <p>
     * TODO:
     *  <ol>
     *  <li>后台启动入口一（构造/重启恢复）：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}
     *  → 调度器通过 ThreadFactory 创建 {@code mq-delayed-message-release-timer-<brokerName>} 守护工作线程
     *  → {@link com.xhj.mq.broker.BrokerController#runDelayedMessageReleaseTask()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）；released 大于 0 时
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
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）；released 大于 0 时
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  </ol>
     *  这是调度器每轮调用的方法，不在此创建线程。构造阶段还有直接 releaseDueMessages 的路径，它不是本后台任务。
     *  单元测试可以手动调用本方法验证时钟边界；这不是新增的生产触发入口。
     */
    synchronized void runDelayedMessageReleaseTask() {
        // releaseDueMessages 先检查存储；异常终止本次周期任务，后续不再安排放行。
        if (closed) {
            return;
        }
        int released = messageStore.releaseDueMessages(millisTimeSupplier.getAsLong());
        if (released > 0) {
            saveBrokerState();
            log.info(
                    "BROKER_DELAYED_MESSAGES_RELEASED broker={} count={}",
                    brokerConfig.getBrokerName(),
                    released);
        }
    }

    // ==================== 内部辅助：状态定位与校验（调用方持锁） ====================

    /**
     * 先检查 Broker 和存储是否可用，再确认消费组已配置；不在此修改进度。
     */
    public void checkConsumerGroup(String group) {
        checkBrokerAvailable();
        if (!group2State.containsKey(group)) {
            throw new IllegalArgumentException("未配置该消费者组");
        }
    }

    /**
     * 以消费组和完整队列身份定位状态列表；同时检查 Broker 可用性、组存在及队列订阅关系。
     * <p>调用 {@link #checkConsumerGroup(String)} 完成公共前置检查，业务入口无需再重复调用。
     * 正常服务时调用方持有 Broker 锁；构造恢复期间由构造线程独占。
     * TODO:
     *  <ol>
     *  <li>领取请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → group2State[group].queue2DeliveryStateList[Q]。
     *  </li>
     *  <li>直接确认请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}。
     *  </li>
     *  <li>续期请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}。
     *  </li>
     *  <li>客户端直接死信请求：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}。
     *  </li>
     *  <li>领取内死信保存分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}。
     *  </li>
     *  <li>领取内原记录确认分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}。
     *  </li>
     *  <li>心跳校验：{@link com.xhj.mq.proxy.grpc.v2.client.ClientActivity#heartbeat}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#heartBeat}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}；只校验已有组的订阅，不新建列表。
     *  </li>
     *  <li>恢复记录校验：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}；校验死信原位置对应的订阅。
     *  </li>
     *  <li>恢复逐条进度：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreConsumerProgress}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}；返回列表后由 restoreConsumerProgress 填充 {@link com.xhj.mq.model.consumer.MessageDeliveryState}（{@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 引用同一 {@link com.xhj.mq.model.store.MessageConsumeProgress} 对象）。
     *  </li>
     *  <li>确认结果观察 API：{@link com.xhj.mq.broker.BrokerController#isAcknowledged}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}；awaitAcknowledged 通过 isAcknowledged 观察。
     *  </li>
     *  <li>等待确认观察 API：{@link com.xhj.mq.broker.BrokerController#awaitAcknowledged}
     *  → {@link com.xhj.mq.broker.BrokerController#isAcknowledged}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}；只读取确认状态。
     *  </li>
     *  </ol>
     *  所有分支都返回同一个已存在的 List。Getter 不创建状态，不能把“查到列表”和“随后执行修改”当成同一个动作。
     */
    public List<MessageDeliveryState> getQueueDeliveryStates(
            String group, MessageQueue messageQueue) {
        checkConsumerGroup(group);
        List<MessageDeliveryState> deliveryStateList =
                group2State.get(group).getQueue2DeliveryStateList().get(messageQueue);
        if (deliveryStateList == null) {
            throw new IllegalArgumentException("队列不存在或该消费组未订阅队列所属 Topic");
        }
        return deliveryStateList;
    }

    /**
     * 沿 {@link #getQueueDeliveryStates(String, MessageQueue)} 找队列，再检查 offset 并取出同一条状态。
     * <p>这里检查的是位置，不检查 deliveryId 或有效期限；修改前仍需 {@link #checkActiveDelivery}。
     * TODO:
     *  <ol>
     *  <li>直接确认请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → 取已存在的 List[handle.offset]。
     *  </li>
     *  <li>续期请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → 取已存在的 List[handle.offset]。
     *  </li>
     *  <li>客户端直接死信请求：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → 取已存在的 List[handle.offset]。
     *  </li>
     *  <li>领取内死信保存分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → 取已存在的 List[handle.offset]。
     *  </li>
     *  <li>领取内原记录确认分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → 取已存在的 List[handle.offset]。
     *  </li>
     *  </ol>
     *  本方法只定位 {@link com.xhj.mq.model.consumer.MessageDeliveryState}，不调用 Setter。后续修改由上面对应请求的 Processor 在返回后继续执行；定位本身不读写远端时间。
     */
    public MessageDeliveryState getMessageDeliveryState(String group, ReceiptHandle receiptHandle) {
        Objects.requireNonNull(receiptHandle, "handle");
        List<MessageDeliveryState> deliveryStateList =
                getQueueDeliveryStates(group, receiptHandle.getMessageQueue());
        long offset = receiptHandle.getOffset();
        if (offset < 0 || offset >= deliveryStateList.size()) {
            throw new ProxyException(
                    ProxyExceptionCode.INVALID_RECEIPT_HANDLE, "投递凭据已过期、被替换或不属于当前消息");
        }
        return deliveryStateList.get((int) offset);
    }

    /**
     * 调用方已定位记录并持有 Broker 锁；这里只核对当前凭据与期限，不再按组、队列、偏移重新查找。
     */
    public void checkActiveDelivery(
            ReceiptHandle receiptHandle, MessageDeliveryState messageDeliveryState) {
        if (!receiptHandle.equals(messageDeliveryState.getHandle())
                || !isDeliveryActive(messageDeliveryState, nanoTime())) {
            throw new ProxyException(
                    ProxyExceptionCode.INVALID_RECEIPT_HANDLE, "投递凭据已过期、被替换或不属于当前消息");
        }
    }

    /**
     * 判断本组记录是否仍被一次有效领取占用，不修改状态。
     * <p>本组未排除、未确认、存在凭据且未到再次可领时间，才算仍被占用。
     * 这不是首次可领取判断；首次时间由 MessageStore 的 readyOffsets 决定。
     * TODO:
     *  这是只读判断。时间超过 availableAt 可使返回值从 true 变成 false，但没有在这里清空 handle、更新期限或删除批次项。
     *  下次 {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)} 真正重新领取时，才重设 handle/availableAt 并增加 Broker 次数。
     */
    public boolean isDeliveryActive(MessageDeliveryState messageDeliveryState, long now) {
        MessageConsumeProgress messageConsumeProgress = messageDeliveryState.getProgress();
        return !messageConsumeProgress.isAcknowledged()
                && messageDeliveryState.getHandle() != null
                && now - messageDeliveryState.getAvailableAt() < 0;
    }

    /**
     * 每次投递或续期都使用独立身份。
     */
    public ReceiptHandle createReceiptHandle(MessageQueue messageQueue, long offset) {
        return new ReceiptHandle(messageQueue, offset, UUID.randomUUID().toString());
    }

    /**
     * 检查存储健康、此前保存失败和关闭状态；任一不满足就拒绝继续处理，不仅仅检查 closed。
     */
    public void checkBrokerAvailable() {
        if (closed) {
            throw new IllegalStateException("Broker 已关闭");
        }
        messageStore.checkHealthy();
    }

    // ==================== 内部辅助：保存、恢复与结果组装（持锁或构造独占） ====================

    /**
     * 操作成功返回之前提交日志、索引及进度检查点；保存失败后停止服务，不能继续使用未确认的工作状态。
     * TODO:
     *  <ol>
     *  <li>全部请求提交入口及 ReceiveMessage 内部的死信保存/确认分支，逐条见 {@link com.xhj.mq.model.store.BrokerState#commitLogOffset}，不是任意 Processor 都会调用本方法。
     *  </li>
     *  <li>构造直接提交：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}（返回构造方法）
     *  → {@link com.xhj.mq.store.DefaultMessageStore#start()}（返回构造方法）
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回构造方法）
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  <li>后台启动入口一（构造/重启恢复）：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#startDelayedMessageReleaseTimerIfNeeded()}
     *  → {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay(Runnable, long, long, java.util.concurrent.TimeUnit)}
     *  → 调度器通过 ThreadFactory 创建 {@code mq-delayed-message-release-timer-<brokerName>} 守护工作线程
     *  → {@link com.xhj.mq.broker.BrokerController#runDelayedMessageReleaseTask()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）；有放行变化才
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
     *  → {@link com.xhj.mq.store.DefaultMessageStore#releaseDueMessages(long)}（返回 released 到 runDelayedMessageReleaseTask）；有放行变化才
     *  → {@link com.xhj.mq.broker.BrokerController#saveBrokerState()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#save()}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#saveState}。
     *  </li>
     *  </ol>
     *  本方法是共同提交尾部；请求分支的根 Activity 不由它推断，而是在 commitLogOffset 的入口清单中明确给出。
     *  调用方持有本 Broker 监视器或仍处于构造独占阶段；没有另起保存线程，失败后不会回滚内存继续接单。
     */
    public void saveBrokerState() {
        try {
            messageStore.save();
        } finally {
            // 存储统一记录失败；Broker 只负责停止放行，不能继续使用未确认的内存状态。
            if (messageStore.hasFailure() && delayedMessageReleaseTimer != null) {
                delayedMessageReleaseTimer.shutdownNow();
            }
        }
    }

    /**
     * 先恢复正文，再按位置恢复死信和消费状态；固定路由配置不一致时拒绝打开。
     */
    private void restoreBrokerState(BrokerState savedState) {
        // 1. 核对保存状态格式、固定路由和消费组；与启动配置不匹配时拒绝恢复。
        if (savedState.getFormatVersion() != BrokerState.FORMAT_VERSION
                || !brokerConfig.getBrokerName().equals(savedState.getBrokerName())
                || savedState.getTopics() == null
                || savedState.getTopics().size() != brokerConfig.getTopics().size()
                || savedState.getGroup2Deliveries() == null
                || !group2State.keySet().equals(savedState.getGroup2Deliveries().keySet())
                || savedState.getDeadLetters() == null
                || savedState.getDeadLetters().size() > brokerConfig.getDeadLetterCapacity()) {
            throw new IllegalArgumentException("状态文件的版本或结构不合法，或与当前 Broker 配置不符");
        }
        // TODO:即使某 Topic 还没有消息，也必须校验订阅关系；不能仅凭消费记录推断订阅。
        Map<String, Set<String>> group2TopicNameSet = new LinkedHashMap<>();
        for (SubscriptionGroupConfig subscriptionGroupConfig : brokerConfig.getConsumerGroups()) {
            group2TopicNameSet.put(
                    subscriptionGroupConfig.getGroupName(), subscriptionGroupConfig.getTopics());
        }
        if (!group2TopicNameSet.equals(savedState.getGroup2Topics())) {
            throw new IllegalArgumentException("文件中的消费组订阅与启动配置不一致");
        }
        messageStore.validateQueues(savedState.getQueues());
        Set<String> restoredTopicNameSet = new HashSet<>();
        for (TopicState saved : savedState.getTopics()) {
            if (saved == null || !restoredTopicNameSet.add(saved.getTopicName())) {
                throw new IllegalArgumentException("文件中的 Topic 定义为空或重复");
            }
            TopicConfig topicConfig = getTopicConfig(saved.getTopicName());
            if (!topicConfig.getMessageType().name().equals(saved.getMessageType())
                    || topicConfig.getQueueCount() != saved.getQueueCount()
                    || saved.getNextQueueId() < 0
                    || saved.getNextQueueId() >= topicConfig.getQueueCount()) {
                throw new IllegalArgumentException("文件中的 Topic 定义与配置不符，或轮询队列号越界");
            }
            topicName2State.put(saved.getTopicName(), saved);
        }

        // 2. 校验死信的原消息位置，并为同一份记录建立编号索引。
        for (DeadLetterRecord savedDeadLetterRecord : savedState.getDeadLetters()) {
            if (savedDeadLetterRecord == null
                    || savedDeadLetterRecord.getDeadLetterId() == null
                    || savedDeadLetterRecord.getDeadLetterId().isBlank()
                    || !group2State.containsKey(savedDeadLetterRecord.getConsumerGroup())
                    || savedDeadLetterRecord.getDeliveryAttempts() <= 0) {
                throw new IllegalArgumentException("文件中的死信记录为空或字段不合法");
            }
            // 业务原因可以未上报；恢复后同样提供明确说明，避免管理响应向 Protobuf 传入 null。
            if (savedDeadLetterRecord.getFailure() == null
                    || savedDeadLetterRecord.getFailure().isEmpty()) {
                savedDeadLetterRecord.setFailure(UNREPORTED_FAILURE_DESCRIPTION);
            }
            SendReceipt receipt =
                    getStoredReceipt(
                            savedDeadLetterRecord.getTopic(),
                            savedDeadLetterRecord.getQueueId(),
                            savedDeadLetterRecord.getOffset());
            getQueueDeliveryStates(
                    savedDeadLetterRecord.getConsumerGroup(), receipt.getMessageQueue());
            if (deadLetterId2Record.putIfAbsent(
                            savedDeadLetterRecord.getDeadLetterId(), savedDeadLetterRecord)
                    != null) {
                throw new IllegalArgumentException("死信编号重复");
            }
        }

        // 3. 恢复各组进度；死信通过原消息位置与本组进度关联。
        for (Map.Entry<String, List<MessageConsumeProgress>> entry :
                savedState.getGroup2Deliveries().entrySet()) {
            restoreConsumerProgress(entry.getKey(), entry.getValue());
        }
    }

    /**
     * 恢复消费组进度；未确认且没有已存死信的已放行消息可重新领取，已有死信则先补确认。
     * 旧未确认凭据失效，Broker 领取次数不归零，已确认凭据仍可重复确认。
     * 首次定时由消息存储单独恢复，不因清除进程内的不可见期限而提前投递。
     * TODO:
     *  将已加载的 {@link com.xhj.mq.model.store.MessageConsumeProgress} 放回运行索引：按 topic/queueId 找队列，再向它的 List 加入 MessageDeliveryState({@link com.xhj.mq.model.store.MessageConsumeProgress})；不是复制 {@link com.xhj.mq.model.store.MessageConsumeProgress}。
     *  新进程不恢复未确认的旧 handle/期限；已确认记录的 handle 使用保存令牌重建以支持重复 Ack。FIFO 批次表不在这里恢复。
     */
    private void restoreConsumerProgress(String group, List<MessageConsumeProgress> progressList) {
        int messageCount =
                group2State.get(group).getQueue2DeliveryStateList().keySet().stream()
                        .mapToInt(messageStore::size)
                        .sum();
        if (progressList == null || progressList.size() != messageCount) {
            throw new IllegalArgumentException("文件中的消费进度数量与消息记录数不一致");
        }
        for (MessageConsumeProgress savedMessageConsumeProgress : progressList) {
            if (savedMessageConsumeProgress == null) {
                throw new IllegalArgumentException("文件中的消费进度记录不能为空");
            }
            SendReceipt receipt =
                    getStoredReceipt(
                            savedMessageConsumeProgress.getTopic(),
                            savedMessageConsumeProgress.getQueueId(),
                            savedMessageConsumeProgress.getOffset());
            List<MessageDeliveryState> deliveryStateList =
                    getQueueDeliveryStates(group, receipt.getMessageQueue());
            if (savedMessageConsumeProgress.getOffset() != deliveryStateList.size()
                    || savedMessageConsumeProgress.getDeliveryAttempt() < 0
                    || (savedMessageConsumeProgress.isAcknowledged()
                            && (savedMessageConsumeProgress.getDeliveryAttempt() == 0
                                    || savedMessageConsumeProgress.getAcknowledgedDeliveryId()
                                            == null
                                    || savedMessageConsumeProgress
                                            .getAcknowledgedDeliveryId()
                                            .isBlank()))) {
                throw new IllegalArgumentException("文件中的消费进度位置、次数或已确认凭据不合法");
            }
            MessageDeliveryState messageDeliveryState =
                    new MessageDeliveryState(savedMessageConsumeProgress);
            messageDeliveryState.setAvailableAt(nanoTime());
            messageDeliveryState.setHandle(
                    savedMessageConsumeProgress.isAcknowledged()
                            ? new ReceiptHandle(
                                    receipt.getMessageQueue(),
                                    receipt.getOffset(),
                                    savedMessageConsumeProgress.getAcknowledgedDeliveryId())
                            : null);
            DeadLetterRecord deadLetter =
                    deadLetterId2Record.get(savedMessageConsumeProgress.getDeadLetterId());
            if (savedMessageConsumeProgress.getDeadLetterId() != null
                    && (deadLetter == null
                            || !group.equals(deadLetter.getConsumerGroup())
                            || !receipt.equals(
                                    getStoredReceipt(
                                            deadLetter.getTopic(),
                                            deadLetter.getQueueId(),
                                            deadLetter.getOffset())))) {
                throw new IllegalArgumentException("消费进度与死信记录不对应");
            }
            deliveryStateList.add(messageDeliveryState);
        }
        for (MessageQueue messageQueue :
                group2State.get(group).getQueue2DeliveryStateList().keySet()) {
            if (group2State.get(group).getQueue2DeliveryStateList().get(messageQueue).size()
                    != messageStore.size(messageQueue)) {
                throw new IllegalArgumentException("文件中某个队列缺少该消费组的进度记录");
            }
        }
    }

    /**
     * 校验队列号，按原位置读取消息编号并构造保存回执；不创建另一种消息内容模型。
     */
    public SendReceipt getStoredReceipt(String topic, int queueId, long offset) {
        List<MessageQueue> queueList = getMessageQueues(topic);
        if (queueId < 0 || queueId >= queueList.size()) {
            throw new IllegalArgumentException("队列编号超出 Topic 配置范围");
        }
        MessageQueue messageQueue = queueList.get(queueId);
        StoredMessage storedMessage = messageStore.getMessage(messageQueue, offset);
        return new SendReceipt(storedMessage.getMessageId(), messageQueue, offset);
    }

    // ==================== 时钟读取与时间换算（无需对象锁） ====================

    /**
     * 单调时间，用于续期上限；不是业务事件时间。
     */
    public long nanoTime() {
        return nanoTimeSupplier.getAsLong();
    }

    /**
     * 校验有限的正时间间隔。
     */
    public static long positiveNanos(Duration duration) {
        long nanos = Objects.requireNonNull(duration, "duration").toNanos();
        if (nanos <= 0 || nanos > Long.MAX_VALUE / 4) {
            throw new IllegalArgumentException("时间间隔必须为合理正数");
        }
        return nanos;
    }

    // ==================== 核心处理器与共享状态访问 ====================

    /**
     * 核心操作由对应处理器承担，Controller 只组装其持有关系。
     */
    private final SendMessageProcessor sendMessageProcessor = new SendMessageProcessor(this);

    /**
     * 返回本 Broker 持有的处理器。
     */
    public SendMessageProcessor getSendMessageProcessor() {
        return sendMessageProcessor;
    }

    /**
     * 核心操作由对应处理器承担，Controller 只组装其持有关系。
     */
    private final PopMessageProcessor popMessageProcessor = new PopMessageProcessor(this);

    /**
     * 返回本 Broker 持有的处理器。
     */
    public PopMessageProcessor getPopMessageProcessor() {
        return popMessageProcessor;
    }

    /**
     * 核心操作由对应处理器承担，Controller 只组装其持有关系。
     */
    private final AckMessageProcessor ackMessageProcessor = new AckMessageProcessor(this);

    /**
     * 返回本 Broker 持有的处理器。
     */
    public AckMessageProcessor getAckMessageProcessor() {
        return ackMessageProcessor;
    }

    /**
     * 核心操作由对应处理器承担，Controller 只组装其持有关系。
     */
    private final ChangeInvisibleTimeProcessor changeInvisibleTimeProcessor =
            new ChangeInvisibleTimeProcessor(this);

    /**
     * 返回本 Broker 持有的处理器。
     */
    public ChangeInvisibleTimeProcessor getChangeInvisibleTimeProcessor() {
        return changeInvisibleTimeProcessor;
    }

    /**
     * 核心操作由对应处理器承担，Controller 只组装其持有关系。
     */
    private final ClientManageProcessor clientManageProcessor = new ClientManageProcessor(this);

    /**
     * 返回本 Broker 持有的处理器。
     */
    public ClientManageProcessor getClientManageProcessor() {
        return clientManageProcessor;
    }

    /**
     * 处理器使用的共享状态或依赖；可变状态访问要求持有本 Controller 监视器。
     */
    public MessageStore getMessageStore() {
        return messageStore;
    }

    /**
     * 处理器使用的共享状态或依赖；可变状态访问要求持有本 Controller 监视器。
     */
    public LongSupplier getMillisTimeSupplier() {
        return millisTimeSupplier;
    }

    /**
     * 处理器使用的共享状态或依赖；可变状态访问要求持有本 Controller 监视器。
     */
    public Map<String, List<MessageQueue>> getTopicName2QueueList() {
        return topicName2QueueList;
    }

    /**
     * 处理器使用的共享状态或依赖；可变状态访问要求持有本 Controller 监视器。
     * TODO:
     *  <ol>
     *  <li>只返回 {@link #brokerState} 同一对象；本 Getter 没有赋值、加载或复制动作。
     *  </li>
     *  </ol>
     *  该字段的全部写入/清理根入口已经在属性注释中逐项列出。
     */
    public BrokerState getBrokerState() {
        return brokerState;
    }

    /**
     * 处理器使用的共享状态或依赖；可变状态访问要求持有本 Controller 监视器。
     */
    public Map<String, TopicState> getTopicName2State() {
        return topicName2State;
    }

    /**
     * 处理器使用的共享状态或依赖；可变状态访问要求持有本 Controller 监视器。
     * TODO:
     *  <ol>
     *  <li>只返回 {@link #group2State} 同一对象；本 Getter 没有赋值、加载或复制动作。
     *  </li>
     *  </ol>
     *  该字段的全部写入/清理根入口已经在属性注释中逐项列出。
     */
    public Map<String, ConsumerGroupState> getGroup2State() {
        return group2State;
    }

    /**
     * 处理器使用的共享状态或依赖；可变状态访问要求持有本 Controller 监视器。
     * TODO:
     *  <ol>
     *  <li>只返回 {@link #queueLevelConsumerManager} 同一对象；本 Getter 没有赋值、加载或复制动作。
     *  </li>
     *  </ol>
     *  该字段的全部写入/清理根入口已经在属性注释中逐项列出。
     */
    public QueueLevelConsumerManager getQueueLevelConsumerManager() {
        return queueLevelConsumerManager;
    }

    /**
     * 处理器使用的共享状态或依赖；可变状态访问要求持有本 Controller 监视器。
     */
    public Map<String, DeadLetterRecord> getDeadLetterId2Record() {
        return deadLetterId2Record;
    }

    /**
     * 处理器使用的共享状态或依赖；可变状态访问要求持有本 Controller 监视器。
     */
    public Map<String, ConsumerRegistration> getClientId2Registration() {
        return clientId2Registration;
    }

    /**
     * 本 Broker 的装配配置。
     */
    public BrokerConfig getBrokerConfig() {
        return brokerConfig;
    }
}
