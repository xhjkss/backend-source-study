package com.xhj.mq.store;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.model.store.BrokerState;
import com.xhj.mq.model.store.MessageQueueState;
import com.xhj.mq.model.store.StoredMessage;
import com.xhj.mq.model.store.TopicState;
import com.xhj.mq.store.config.MessageStoreConfig;
import com.xhj.mq.store.queue.ConsumeQueueStore;
import com.xhj.mq.store.queue.CqUnit;

import lombok.extern.slf4j.Slf4j;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * DefaultMessageStore
 * <p>
 * 源码对照：{@link org.apache.rocketmq.store.DefaultMessageStore}。
 * <p>
 * TODO:
 *  先看数量关系：本例每次新增一条消息记录，只追加一行 CommitLog 和一行所属队列的 CqUnit；不是一条消息一个 jsonl 文件。
 *  CommitLog 的一个段文件可以有多行，且混合多个 Topic/队列；ConsumeQueue 则按一个 Topic/queueId 管理一个 index.jsonl。
 *  所有数字使用同一组已编码数据：broker-a；events 有 Q0/Q1，logs 有 Q0；段跨度设为 512 字节，便于观察切段。
 *  search 只订阅 events，audit 订阅 events 和 logs。六条均为 NORMAL；消息组和首次定时时间未填写。
 *  案例从独立新目录开始，教学用单调时钟在领取与确认阶段不推进，不依赖某个真实日期或读者操作速度。
 *  M1—M6 只是阅读代号，JSON 中是完整 36 位消息 UUID；示例把随机 UUID 替换成等长值，不改变 pos/size。
 *  <pre>
 *  消息 | 正文       | Topic/队列 | queueOffset | pos   | size | 段基址/段内
 *  M1   | hello      | events/Q0  | 0           | 0     | 215  | 0/0
 *  M2   | log-one    | logs/Q0    | 0           | 215   | 218  | 0/215
 *  M3   | world      | events/Q1  | 0           | 512   | 215  | 512/0
 *  M4   | event-two  | events/Q0  | 1           | 727   | 230  | 512/215
 *  M5   | log-two    | logs/Q0    | 1           | 1024  | 218  | 1024/0
 *  M6   | done       | events/Q1  | 1           | 1242  | 211  | 1024/218
 *  </pre>
 *  每次发送成功后观察：同一队列独立编号，写入其他 Topic 不推进它的 queueOffset。操作前后完整阶段如下：
 *  <pre>
 *  阶段       CommitLog 段及其中记录           段数 / 正文记录数 / 索引行数 / 正式 commitLogOffset
 *  空库       无段文件                       0 / 0 / 0 / 0（三条队列的空索引文件已创建）
 *  发送 M1    0:[M1]                         1 / 1 / 1 / 215
 *  发送 M2    0:[M1,M2]                      1 / 2 / 2 / 433
 *  发送 M3    0:[M1,M2],512:[M3]             2 / 3 / 3 / 727
 *  发送 M4    0:[M1,M2],512:[M3,M4]          2 / 4 / 4 / 957
 *  发送 M5    0:[M1,M2],512:[M3,M4],1024:[M5]  3 / 5 / 5 / 1242
 *  发送 M6    0:[M1,M2],512:[M3,M4],1024:[M5,M6]  3 / 6 / 6 / 1453
 *  search 领取 M1：日志和索引逐字节不变，search 的 M1 deliveryAttempt 从 0 变为 1。
 *  search 确认 M1：日志和索引仍不变，search 的 M1 acknowledged 变为 true；audit 对 M1 仍未领取。
 *  </pre>
 *  稳定地完成六条发送后，目录的完整文件布局是（括号是说明，不属于文件名）：
 *  <pre>
 *  storePathRootDir/
 *  ├─ broker.lock（进程持有目录锁；关闭后文件可以保留）
 *  ├─ checkpoint.json（提交边界 1453；消息编号、候选顺序、订阅和各组进度，无第二份正文）
 *  ├─ commitlog/
 *  │  ├─ 00000000000000000000.jsonl（M1、M2，共 433 字节）
 *  │  ├─ 00000000000000000512.jsonl（M3、M4，共 445 字节）
 *  │  └─ 00000000000000001024.jsonl（M5、M6，共 429 字节）
 *  └─ consumequeue/
 *     ├─ ZXZlbnRz（events 的路径编码）/
 *     │  ├─ 0/index.jsonl（M1、M4 的两条地址索引）
 *     │  └─ 1/index.jsonl（M3、M6 的两条地址索引）
 *     └─ bG9ncw（logs 的路径编码）/
 *        └─ 0/index.jsonl（M2、M5 的两条地址索引）
 *  </pre>
 *  本例恰有三个日志段和三条队列，但不是一一对应：每段混合队列，同一队列也跨多个段。每段两条同样不是固定规则，取决于编码长度。
 *  三个日志文件实际共 1307 字节；段间未用的 79+67 字节未填零，所以提交边界 1453 不是文件大小之和。
 *  checkpoint.json.tmp 只在提交期间写入，原子替换后不在上述稳定目录中；恢复不以它为正式版本。
 *  检查点中的 search 进度有 4 条，audit 有 6 条，共 10 条进度，但正文仍只有 6 条；消息副本与订阅组进度不是同一种数量。
 *  顺着 {@link CommitLog} 看三个日志段的真实 JSONL，顺着 {@link ConsumeQueue} 看三个索引文件，顺着 {@link StoreCheckpoint} 看领取与确认前后的完整进度对象。
 *  写入 {@link #putMessage} 先追加正文和索引；{@link #saveState} 再按日志 force、索引 force、临时检查点 force、原子替换的顺序提交。
 *  读取 {@link #getMessage} 先查 CqUnit，再按 pos/size 从日志读取；恢复 {@link #load} 先校验重建，Broker 核对后 {@link #start} 才截断未提交尾部。
 *  状态修改共用 BrokerController 监视器；提交失败后停止服务，不把多个文件误认为一个可自动回滚的数据库事务。
 *
 * @author XJks
 * @description 磁盘存储实现：CommitLog 保存正文，ConsumeQueue 保存位置索引，StoreCheckpoint 保存提交边界与元数据。
 * <p>共用算法操作 {@link #getState()} 中的消息记录，定义记录编号、容量和首次可领取顺序。
 * 本例保留存储分层，使用 JSON 编码与同步刷盘，不提供纯内存替代模式。
 * {@link BrokerController} 在同一个锁内调用，完成一次业务操作后调用 {@link #save()}，
 * 将消息变化与消费进度一起保存。名字沿用 RocketMQ MessageStore，方法是本例精简接口。
 */
@Slf4j
public class DefaultMessageStore implements MessageStore {
    /**
     * 正文追加日志。
     */
    private final CommitLog commitLog;

    /**
     * 只有 Broker 完成恢复校验后才允许写入。
     */
    private boolean started;

    /**
     * 每队列逻辑位置索引。
     */
    private final ConsumeQueueStore consumeQueueStore;

    /**
     * 元数据与已提交日志边界。
     */
    private final StoreCheckpoint storeCheckpoint;

    /**
     * 使用源码式存储配置，不创建内存策略。
     */
    public DefaultMessageStore(MessageStoreConfig config) {
        // 1. 根目录属于当前 Broker；构造组件本身不等于已经打开目录或取得文件锁。
        Path directory =
                Objects.requireNonNull(config.getStorePathRootDir(), "directory")
                        .toAbsolutePath()
                        .normalize();
        // 2. 正文共用 commitlog，队列索引按 Topic/queueId 放在 consumequeue。
        this.commitLog =
                new CommitLog(directory.resolve("commitlog"), config.getMappedFileSizeCommitLog());
        this.consumeQueueStore = new ConsumeQueueStore(directory.resolve("consumequeue"));
        // 3. 检查点和 broker.lock 直接放在根目录，实际打开与恢复从 load 开始。
        this.storeCheckpoint = new StoreCheckpoint(directory);
    }

    /**
     * 调用方显式传入持久目录；测试目录由 JUnit 管理，正常关闭不会删除数据。
     */
    public DefaultMessageStore(Path directory) {
        this(MessageStoreConfig.builder().storePathRootDir(directory).build());
    }

    /**
     * 当前打开实例的容量和主题配置；不保存消息正文。
     */
    protected BrokerConfig brokerConfig;

    /**
     * 磁盘操作失败后拒绝继续读写，避免使用未完成的数据。
     */
    protected RuntimeException storageRuntimeException;

    /**
     * 当前工作状态，由 Broker 在同一把锁内修改；消息与各组进度共同组成一次保存边界。
     */
    protected BrokerState state;

    /**
     * 打开目录并恢复已提交消息，返回供 Broker 继续校验的工作状态。
     * <p>
     * TODO:
     *  正式检查点由 {@link StoreCheckpoint#load()} 读取；返回 null 还必须确认 CommitLog 没有旧数据，才可建立空库。
     *  {@link BrokerState#commitLogOffset} 给出日志已提交末尾，{@link CommitLog#recover(long)} 仅校验该边界内的完整记录。
     *  检查点的 messages 在磁盘上只有消息编号；这里逐条核对队列、逻辑 offset 和 messageId，再从日志补回正文。
     *  只能重建可派生的 ConsumeQueue 索引，不能在这里先截断正文。调用方随后校验 Broker/Topic/订阅，成功后才 {@link #start}。
     *  已提交前缀损坏、身份或数量不一致都拒绝打开；不能把错误当成空库，也不能用内存工作集覆盖它。
     */
    public synchronized BrokerState load(BrokerConfig brokerConfig) {
        if (this.brokerConfig != null) {
            throw new IllegalStateException("存储已被一个 Broker 使用");
        }
        this.brokerConfig = Objects.requireNonNull(brokerConfig, "config");
        storageRuntimeException = null;
        try {
            // 1. 取得整个目录的进程级独占锁，只读取正式检查点；临时文件不决定恢复结果。
            BrokerState saved = storeCheckpoint.load();
            if (saved == null) {
                if (commitLog.hasData()) {
                    throw new IllegalStateException("检查点缺失，不能将已有 CommitLog 当作空库覆盖");
                }
                state = emptyState();
            } else {
                state = saved;
            }
            if (state.getQueues() == null) {
                throw new IllegalStateException("检查点缺少队列");
            }
            // 2. 只解析检查点覆盖的日志前缀，取得每条正文的队列身份、逻辑位置和物理字节位置。
            List<DispatchRequest> dispatchRequestList =
                    commitLog.recover(state.getCommitLogOffset());
            Map<MessageQueue, MessageQueueState> queueStateMap = new LinkedHashMap<>();
            Map<MessageQueue, Integer> queueOffsetMap = new HashMap<>();
            int expectedCount = 0;
            for (MessageQueueState queue : state.getQueues()) {
                if (queue == null || queue.getMessages() == null || queue.getTopic() == null) {
                    throw new IllegalStateException("检查点队列缺少必要数据");
                }
                MessageQueue identity =
                        new MessageQueue(
                                state.getBrokerName(), queue.getTopic(), queue.getQueueId());
                if (queueStateMap.put(identity, queue) != null) {
                    throw new IllegalStateException("检查点队列重复");
                }
                expectedCount += queue.getMessages().size();
            }
            if (expectedCount != dispatchRequestList.size()) {
                throw new IllegalStateException("检查点与 CommitLog 的记录数不一致");
            }
            // 3. 将检查点编号与日志正文逐条关联；先核对数量与身份，禁止带着不一致的数据继续恢复。
            for (DispatchRequest request : dispatchRequestList) {
                MessageQueueState queue = queueStateMap.get(request.getMessageQueue());
                int expectedOffset = queueOffsetMap.getOrDefault(request.getMessageQueue(), 0);
                if (queue == null
                        || request.getConsumeQueueOffset() != expectedOffset
                        || expectedOffset >= queue.getMessages().size()) {
                    throw new IllegalStateException("检查点与日志的逻辑位置不一致");
                }
                StoredMessage metadata = queue.getMessages().get(expectedOffset);
                StoredMessage record =
                        commitLog.getMessage(
                                request.getMessageQueue(),
                                expectedOffset,
                                request.getCommitLogOffset(),
                                request.getMsgSize());
                if (metadata == null || !record.getMessageId().equals(metadata.getMessageId())) {
                    throw new IllegalStateException("检查点消息身份与 CommitLog 不一致");
                }
                queue.getMessages().set(expectedOffset, record);
                queueOffsetMap.put(request.getMessageQueue(), expectedOffset + 1);
            }
            // 4. 正文核对完成后重建派生索引；这个步骤可重写 index.jsonl，但不修改 CommitLog。
            consumeQueueStore.recover(new ArrayList<>(queueStateMap.keySet()), dispatchRequestList);
            // 5. 新目录先保存空检查点；已有目录返回恢复状态，继续交给 Broker 校验配置后再 start。
            if (saved == null) {
                saveState(state);
            }
            return state;
        } catch (RuntimeException | Error exception) {
            try {
                shutdown();
            } catch (RuntimeException closeException) {
                exception.addSuppressed(closeException);
            }
            throw exception;
        }
    }

    /**
     * 提交当前消息变化与消费进度；调用方只有成功返回后才可报告操作成功。
     * <p>
     * TODO:
     *  调用方已持有 BrokerController 锁，{@link #saveState} 依次保存日志、队列索引与元数据检查点。
     *  提交中出错时记录 storageRuntimeException，后续操作由 {@link #checkHealthy()} 拒绝；不假装已经回滚。
     *  失败可能发生在正式检查点已被替换之后，因此异常也不证明一定未提交；重启仍以正式检查点核对日志。
     */
    public final void save() {
        BrokerState current = getState();
        try {
            saveState(current);
        } catch (RuntimeException runtimeException) {
            storageRuntimeException = runtimeException;
            log.error("STORE_SAVE_FAILED store={}", getClass().getSimpleName(), runtimeException);
            throw runtimeException;
        }
    }

    /**
     * 按依赖顺序刷盘并发布新的正式检查点，不再写入第二份消息正文。
     * <p>
     * TODO:
     *  本方法全部生产根入口在 {@link com.xhj.mq.model.store.BrokerState#commitLogOffset} 逐条列出，含新目录 load 的首次保存、构造恢复提交、具体 Activity 请求及后台三种启动链。
     *  以下是公共提交尾部内部的先后步骤，不表示每个请求都会执行一次保存。
     *  1. CommitLog 先 force，使待提交正文先于元数据检查点写出；切段时旧日志段也会先 force。
     *  2. ConsumeQueue 全部 force，保存逻辑 offset 到正文位置的映射；索引虽可重建，也不能遗漏当前提交的写出。
     *  3. 将日志追加末尾填入工作状态。此时只改了内存中的 commitLogOffset，还不是正式检查点已发布。
     *  4. {@link StoreCheckpoint#flush(BrokerState)} 写临时文件、force，再用原子替换发布新的正式检查点。
     *  多个文件不是一次联合原子写入；恢复用正式检查点边界解释哪些正文已提交、哪些尾部应舍弃。
     */
    protected void saveState(BrokerState current) {
        // 1. 先保证本次检查点要引用的正文已经执行同步刷盘。
        commitLog.flush();
        // 2. 再刷出由这些正文派生的位置索引；它不保存消费组的确认进度。
        consumeQueueStore.flush();
        // 3. 生成这次提交候选的日志末尾；磁盘上的旧检查点此时仍然有效。
        current.setCommitLogOffset(commitLog.getMaxOffset());
        // 4. 最后发布新检查点；确认状态与本次正文边界从同一份正式文件恢复。
        storeCheckpoint.flush(current);
    }

    /**
     * 取得当前工作状态；保存失败或关闭后不能再使用。
     */
    public final BrokerState getState() {
        checkHealthy();
        if (state == null) {
            throw new IllegalStateException("存储尚未打开");
        }
        return state;
    }

    /**
     * 释放日志、索引、目录锁与工作集，不删除已经保存的文件。
     * <p>
     * TODO:
     *  关闭不是提交：本方法不调用 saveState，也不把未提交操作变成成功操作。正常操作必须在返回成功前完成 {@link #save}。
     *  即使某个资源关闭失败，也继续尝试释放其他资源；保留主要错误，避免目录锁或通道遗留。
     */
    @Override
    public synchronized void shutdown() {
        RuntimeException failure = null;
        try {
            commitLog.close();
        } catch (RuntimeException exception) {
            failure = exception;
        }
        try {
            consumeQueueStore.close();
        } catch (RuntimeException exception) {
            if (failure == null) {
                failure = exception;
            } else {
                failure.addSuppressed(exception);
            }
        }
        try {
            storeCheckpoint.close();
        } catch (RuntimeException exception) {
            if (failure == null) {
                failure = exception;
            } else {
                failure.addSuppressed(exception);
            }
        }
        brokerConfig = null;
        state = null;
        started = false;
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * 自动资源管理适配，实际关闭行为与源码 shutdown 对应。
     */
    @Override
    public void close() {
        shutdown();
    }

    /**
     * 在 Broker 完成恢复校验之后启用追加，不创建后台刷盘线程。
     * <p>
     * TODO:
     *  调用顺序必须是 {@link #load} → Broker.restoreBrokerState 校验名称/Topic/订阅 → 本方法。
     *  这里只检查工作状态已加载，调用方负责前一步的 Broker 校验；不能跳过校验直接截断正文。
     *  {@link CommitLog#truncateDirtyFiles(long)} 才会移除正式检查点之外的未提交尾部；已提交损坏由 load 拒绝而不是在此修补。
     *  最后设置 started，{@link #putMessage} 才允许追加。load 与 start 分开正是为了避免校验失败却先破坏原日志。
     */
    @Override
    public void start() {
        if (state == null) {
            throw new IllegalStateException("存储尚未加载");
        }
        commitLog.truncateDirtyFiles(state.getCommitLogOffset());
        started = true;
    }

    /**
     * 存储发生 IO 错误后，所有业务入口均应拒绝继续操作。
     */
    public final void checkHealthy() {
        if (storageRuntimeException != null) {
            throw new IllegalStateException("存储操作失败，请关闭并重新打开 Broker", storageRuntimeException);
        }
        try {
            storeCheckpoint.checkHealthy();
        } catch (RuntimeException runtimeException) {
            storageRuntimeException = runtimeException;
            log.error("STORE_CHECK_FAILED store={}", getClass().getSimpleName(), runtimeException);
            throw runtimeException;
        }
    }

    /**
     * 用于失败后关闭资源，不能因为还有消费者登记而拒绝关闭。
     */
    public final boolean hasFailure() {
        return storageRuntimeException != null;
    }

    /**
     * 为首次打开建立唯一工作状态；正文进入 CommitLog，Topic 轮询、候选位置和进度进入元数据检查点。
     */
    protected final BrokerState emptyState() {
        BrokerState initial =
                BrokerState.builder()
                        .formatVersion(BrokerState.FORMAT_VERSION)
                        .brokerName(brokerConfig.getBrokerName())
                        .topics(new ArrayList<>())
                        .queues(new ArrayList<>())
                        .group2Topics(new LinkedHashMap<>())
                        .group2Deliveries(new LinkedHashMap<>())
                        .deadLetters(new ArrayList<>())
                        .build();
        for (TopicConfig topicConfig : brokerConfig.getTopics()) {
            TopicState definition = new TopicState();
            definition.setTopicName(topicConfig.getTopicName());
            definition.setMessageType(topicConfig.getMessageType().name());
            definition.setQueueCount(topicConfig.getQueueCount());
            initial.getTopics().add(definition);
            for (int queueId = 0; queueId < topicConfig.getQueueCount(); queueId++) {
                MessageQueueState queue =
                        MessageQueueState.builder()
                                .topic(topicConfig.getTopicName())
                                .queueId(queueId)
                                .messages(new ArrayList<>())
                                .readyOffsets(new ArrayList<>())
                                .build();
                initial.getQueues().add(queue);
            }
        }
        brokerConfig
                .getConsumerGroups()
                .forEach(
                        group -> {
                            initial.getGroup2Topics()
                                    .put(group.getGroupName(), Set.copyOf(group.getTopics()));
                            initial.getGroup2Deliveries()
                                    .put(group.getGroupName(), new ArrayList<>());
                        });
        return initial;
    }

    /**
     * 追加正文和队列索引，返回内部保存位置；本方法还没有发布本次检查点。
     * <p>
     * TODO:
     *  queueOffset 是本队列第几条消息；CommitLog 返回的是跨 Topic/队列共享的日志字节地址，两者不能混用。
     *  {@link CommitLog#putMessage} → {@link ConsumeQueueStore#putMessagePositionInfoWrapper} 后才更新工作集的 messages。
     *  返回 SendReceipt 不代表此时已经能向生产者报告成功；{@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage} 还要补齐各组进度并保存检查点。
     *  中途追加或索引写入失败会停止存储；残留的未提交正文由下次合法恢复按检查点处理，不在失败内存上继续追加。
     */
    public final SendReceipt putMessage(MessageQueue messageQueue, Message message) {
        if (!started) {
            throw new IllegalStateException("存储尚未启动");
        }
        // 1. 取得当前工作队列，先核对总条数与正文容量。
        List<MessageQueueState> queueStateList = getState().getQueues();
        long bytes = 0;
        int count = 0;
        for (MessageQueueState entry : queueStateList) {
            for (StoredMessage storedMessage : entry.getMessages()) {
                count++;
                bytes += storedMessage.getMessage().getBodySize();
            }
        }
        if (count >= brokerConfig.getCapacity()
                || message.getBodySize() > brokerConfig.getMaxStoredBytes() - bytes) {
            throw new IllegalStateException("Broker 保存容量已满；已确认记录也占用容量");
        }
        // 2. 在当前队列末尾追加，已确认的记录仍占位置，不复用旧 offset。
        List<StoredMessage> storedMessageList =
                findQueue(queueStateList, messageQueue).getMessages();
        SendReceipt receipt =
                new SendReceipt(
                        UUID.randomUUID().toString(), messageQueue, storedMessageList.size());
        StoredMessage savedStoredMessage = new StoredMessage(receipt.getMessageId(), message);
        try {
            DispatchRequest dispatchRequest =
                    commitLog.putMessage(messageQueue, receipt.getOffset(), savedStoredMessage);
            consumeQueueStore.putMessagePositionInfoWrapper(dispatchRequest);
            storedMessageList.add(savedStoredMessage);
        } catch (RuntimeException exception) {
            storageRuntimeException = exception;
            throw exception;
        }

        // 3. 返回保存位置；Broker 在同一把锁内补齐各组进度并调用 save，才报告本次操作成功。
        return receipt;
    }

    /**
     * Broker 保存消息后，检查是否已经可以让消费者领取；可以时把消息保存位置加入 readyOffsets。
     * <p>例如新消息已保存在 messages 的第二条记录，offset=1；允许首次领取时只把数字 1 加入列表。
     * 没有移动或复制那条消息。普通/FIFO 消息立即加入；DELAY 消息未到指定时间则暂不加入。
     * 等指定时间到达后，由 {@link #releaseDueMessages(long)} 加入位置。
     * <p>普通与 FIFO 消息未指定首次时间，保存后即可领取；延迟消息等待其指定时间。
     */
    public final void makeAvailableAt(SendReceipt receipt, Long timestamp, long now) {
        if (timestamp == null || timestamp <= now) {
            List<MessageQueueState> queueStateList = getState().getQueues();
            findQueue(queueStateList, receipt.getMessageQueue())
                    .getReadyOffsets()
                    .add((int) receipt.getOffset());
        }
    }

    /**
     * Broker 找到已到首次领取时间的消息，把它们在 messages 中的保存位置加入 readyOffsets。
     * <p>先保存 late（二十秒）到位置 0，后保存 early（十秒）到位置 1：
     * 十秒后加入数字 1；二十秒后再加入数字 0，列表成为 [1, 0]，正文仍按 late、early 保存。
     * <p>
     * TODO:
     *  readyOffsets 只保存位置编号，不是按读取顺序复制出的第二份消息正文。
     *  本轮发现的到期记录按首次时间排序后追加，已存在的项不重新排序；不能说整个列表永远按时间排序。
     *  列表有某个位置不等于当前组现在还能领取：receive 还要检查该组的确认、占用和次数。
     *
     * <p>这是本例的逐条扫描，不是 RocketMQ 时间轮。Broker 在锁内完成后保存完整状态，再通知等待方。
     * 下一步通过 {@link #readyOffsets(MessageQueue)} 依次取位置，{@link #getMessage(MessageQueue, long)} 取正文。
     *
     * @param now 本轮检查的 Unix 毫秒时刻；不是 nanoTime 或失败重试间隔
     * @return 本轮新加入的位置数；同一位置已经加入时，不再次加入
     */
    public final int releaseDueMessages(long now) {
        // 1. 从当前工作状态取得队列，找出首次定时时间已到、但尚未允许领取的消息。
        List<MessageQueueState> queueStateList = getState().getQueues();
        List<SendReceipt> dueReceiptList = new ArrayList<>();
        for (MessageQueueState queue : queueStateList) {
            Set<Integer> readyOffsetSet = new HashSet<>(queue.getReadyOffsets());
            for (int offset = 0; offset < queue.getMessages().size(); offset++) {
                Long timestamp =
                        queue.getMessages().get(offset).getMessage().getDeliveryTimestamp();
                if (!readyOffsetSet.contains(offset) && timestamp != null && timestamp <= now) {
                    MessageQueue identity =
                            new MessageQueue(
                                    brokerConfig.getBrokerName(),
                                    queue.getTopic(),
                                    queue.getQueueId());
                    dueReceiptList.add(
                            new SendReceipt(
                                    queue.getMessages().get(offset).getMessageId(),
                                    identity,
                                    offset));
                }
            }
        }

        // 2. 按定时时间排序；相同时间按 Topic、队列编号和记录位置确定顺序。
        dueReceiptList.sort(
                Comparator.comparingLong(
                                (SendReceipt receipt) ->
                                        findQueue(queueStateList, receipt.getMessageQueue())
                                                .getMessages()
                                                .get((int) receipt.getOffset())
                                                .getMessage()
                                                .getDeliveryTimestamp())
                        .thenComparing(receipt -> receipt.getMessageQueue().getTopic())
                        .thenComparingInt(receipt -> receipt.getMessageQueue().getQueueId())
                        .thenComparingLong(SendReceipt::getOffset));

        // 3. 将这些原记录的位置加入可领取列表，再写回队列；不重新追加消息正文。
        for (SendReceipt receipt : dueReceiptList) {
            findQueue(queueStateList, receipt.getMessageQueue())
                    .getReadyOffsets()
                    .add((int) receipt.getOffset());
        }
        if (!dueReceiptList.isEmpty()) {
        }

        return dueReceiptList.size();
    }

    /**
     * 返回一个队列中 Broker 已允许开始领取的消息位置列表副本，不返回消息正文。
     * <p>例如结果 [1, 0]：第一个元素的值是 1，Broker 用它读 messages 的第二条记录；
     * 第二个元素的值是 0，Broker 用它读 messages 的第一条记录。
     * 不能用“这是列表的第一个元素”推断应读取 messages 的第一条消息。
     * <p>这是 {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int, long)} 的候选检查顺序。
     * 某组已确认的消息仍在列表里，但该组的 receive 会跳过；并发业务完成顺序也不由此列表决定。
     * <p>完整成功例子：消费者二十秒后才首次领取，Broker 用列表的 1、0 分别读取 early、late；
     * 当前组两条都满足条件时按此顺序返回。两条成功 Ack 后列表不变，该组下次检查两条都跳过。
     * {@link #getMessage(MessageQueue, long)} 负责按保存位置取消息，{@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     * 只修改该组确认结果，不调用本方法删除位置。
     */
    public final List<Integer> readyOffsets(MessageQueue messageQueue) {
        return List.copyOf(findQueue(getState().getQueues(), messageQueue).getReadyOffsets());
    }

    /**
     * 未放行记录表示仍有首次延迟消息需要定时检查。
     */
    public final boolean hasScheduledMessages() {
        return getState().getQueues().stream()
                .anyMatch(queue -> queue.getReadyOffsets().size() < queue.getMessages().size());
    }

    /**
     * 当前队列中保留的记录数，包含已确认记录。
     */
    public final int size(MessageQueue messageQueue) {
        return findQueue(getState().getQueues(), messageQueue).getMessages().size();
    }

    /**
     * 按队列逻辑位置查索引，再从日志读取正文并核对身份。
     * <p>
     * TODO:
     *  1. 先校验 queueOffset 属于该队列，不把它当成 CommitLog 的字节位置。
     *  2. {@link ConsumeQueueStore#get} 返回 {@link CqUnit}，其中 pos/size 指定正文在 CommitLog 中的字节区间。
     *  3. {@link CommitLog#getMessage} 解码该区间并核对队列及逻辑 offset，本方法再对照工作集核对 messageId。
     *  磁盘检查点没有正文，运行中的 messages 虽保留解码正文，读取仍走真实磁盘路径；Ack 不会在这里删除原记录。
     */
    public final StoredMessage getMessage(MessageQueue messageQueue, long offset) {
        // 1. 按队列找到记录列表，并检查队列内位置是否有效。
        List<StoredMessage> storedMessageList =
                findQueue(getState().getQueues(), messageQueue).getMessages();
        if (offset < 0 || offset >= storedMessageList.size()) {
            throw new IllegalArgumentException("消息位置不存在: " + offset);
        }

        // 2. 由逻辑 offset 查 ConsumeQueue，再按物理位置解析 CommitLog；读取值相同不表示 Java 引用相同。
        try {
            CqUnit unit = consumeQueueStore.get(messageQueue, offset);
            StoredMessage record =
                    commitLog.getMessage(messageQueue, offset, unit.getPos(), unit.getSize());
            if (!record.getMessageId().equals(storedMessageList.get((int) offset).getMessageId())) {
                throw new IllegalStateException("正文身份与运行索引不一致");
            }
            return record;
        } catch (RuntimeException exception) {
            storageRuntimeException = exception;
            throw exception;
        }
    }

    /**
     * 全部队列保留的记录数，不是未消费数量。
     */
    public final int getStoredMessageCount() {
        return getState().getQueues().stream().mapToInt(queue -> queue.getMessages().size()).sum();
    }

    /**
     * 校验恢复数据，不把磁盘正文灌入另一种存储实现。
     */
    public final void validateQueues(List<MessageQueueState> queueStateList) {
        if (queueStateList == null
                || queueStateList.size()
                != brokerConfig.getTopics().stream()
                .mapToInt(TopicConfig::getQueueCount)
                .sum()) {
            throw new IllegalArgumentException("队列记录数量与 Topic 配置不一致");
        }
        Set<String> messageIdSet = new HashSet<>();
        Set<MessageQueue> queueIdentitySet = new HashSet<>();
        long bytes = 0;
        int count = 0;
        for (MessageQueueState queue : queueStateList) {
            if (queue == null
                    || queue.getTopic() == null
                    || queue.getMessages() == null
                    || queue.getReadyOffsets() == null) {
                throw new IllegalArgumentException("状态队列结构不合法");
            }
            TopicConfig topicConfig =
                    brokerConfig.getTopics().stream()
                            .filter(entry -> entry.getTopicName().equals(queue.getTopic()))
                            .findFirst()
                            .orElseThrow(() -> new IllegalArgumentException("状态包含未知 Topic"));
            MessageQueue identity =
                    new MessageQueue(
                            brokerConfig.getBrokerName(), queue.getTopic(), queue.getQueueId());
            if (queue.getQueueId() < 0
                    || queue.getQueueId() >= topicConfig.getQueueCount()
                    || !queueIdentitySet.add(identity)) {
                throw new IllegalArgumentException("状态队列越界或重复");
            }
            Set<Integer> readyOffsetSet = new HashSet<>();
            for (Integer offset : queue.getReadyOffsets()) {
                if (offset == null
                        || offset < 0
                        || offset >= queue.getMessages().size()
                        || !readyOffsetSet.add(offset)) {
                    throw new IllegalArgumentException("队列 readyOffsets 含空值、越界或重复的消息位置");
                }
            }
            for (int offset = 0; offset < queue.getMessages().size(); offset++) {
                StoredMessage savedStoredMessage = queue.getMessages().get(offset);
                if (savedStoredMessage == null
                        || savedStoredMessage.getMessageId() == null
                        || savedStoredMessage.getMessageId().isBlank()
                        || !messageIdSet.add(savedStoredMessage.getMessageId())
                        || savedStoredMessage.getMessage() == null) {
                    throw new IllegalArgumentException("文件中的消息记录缺少有效编号或内容，或编号重复");
                }
                Message message = savedStoredMessage.getMessage();
                // 恢复数据仍须符合消息构造约束，且正文的 Topic 必须与所在队列一致。
                try {
                    new Message(
                            message.getTopic(),
                            message.getBody(),
                            message.getMessageGroup(),
                            message.getDeliveryTimestamp());
                } catch (RuntimeException invalidRuntimeException) {
                    throw new IllegalArgumentException("保存的消息内容不合法", invalidRuntimeException);
                }
                if (!queue.getTopic().equals(message.getTopic())) {
                    throw new IllegalArgumentException("消息 Topic 与队列不一致");
                }
                bytes += message.getBodySize();
                count++;
                if (message.getBodySize() > brokerConfig.getMaxMessageBytes()
                        || count > brokerConfig.getCapacity()
                        || bytes > brokerConfig.getMaxStoredBytes()
                        || (topicConfig.getMessageType() == MessageType.FIFO)
                        != (message.getMessageGroup() != null)
                        || (topicConfig.getMessageType() == MessageType.DELAY)
                        != (message.getDeliveryTimestamp() != null)
                        || (!readyOffsetSet.contains(offset)
                        && message.getDeliveryTimestamp() == null)) {
                    throw new IllegalArgumentException("状态消息超过容量或与主题类型不符");
                }
            }
        }
    }

    /**
     * 按完整队列身份找到存储记录；不同 Topic 的 Queue 0 不能共用数组下标。
     */
    private MessageQueueState findQueue(
            List<MessageQueueState> queueStateList, MessageQueue messageQueue) {
        if (!brokerConfig.getBrokerName().equals(messageQueue.getBrokerName())) {
            throw new IllegalArgumentException("队列不属于当前 Broker");
        }
        return queueStateList.stream()
                .filter(
                        saved ->
                                saved.getTopic().equals(messageQueue.getTopic())
                                        && saved.getQueueId() == messageQueue.getQueueId())
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("队列不存在"));
    }
}
