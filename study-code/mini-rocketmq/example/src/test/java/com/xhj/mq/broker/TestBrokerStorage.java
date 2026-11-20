package com.xhj.mq.broker;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.consumer.PushConsumerImpl;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.model.store.BrokerState;
import com.xhj.mq.model.store.DeadLetterRecord;
import com.xhj.mq.model.store.MessageConsumeProgress;
import com.xhj.mq.model.store.StoredMessage;
import com.xhj.mq.proxy.common.ProxyException;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.store.MessageStore;
import com.xhj.mq.store.config.MessageStoreConfig;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.FileLockUtils;
import com.xhj.mq.support.JavaProcessUtils;
import com.xhj.mq.support.ProcessInstance;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.lang.ref.Reference;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * TestBrokerStorage
 *
 * @author XJks
 * @description 先区分正文日志与消费进度，再观察关闭重开、延迟、死信、锁冲突和写失败。
 * <p>完整调用链：{@link BrokerConfig.BrokerConfigBuilder#messageStore(MessageStore)}
 * → {@link BrokerController#BrokerController(BrokerConfig)} → {@link MessageStore#load(BrokerConfig)}
 * → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)} → {@link MessageStore#save}
 * → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage} → {@link MessageStore#save}。
 * 新建 Broker 会再次 load，按同一队列位置恢复正文与每个消费组的进度。
 * <p>按“策略边界 → 基本恢复 → 消费状态 → 提交边界 → 打开校验 → 运行期故障 → 异常退出”阅读。
 * 各测试独立，不依赖 JUnit 的执行先后。多数案例在当前 JVM 中正常 close 后重新创建对象，
 * {@link #testForcedProcessTerminationPreservesMessagesAndAcknowledgements()} 则观察未正常关闭就结束 JVM。
 * 外部写入由本类的 {@link #main(String[])} 调用 {@link #persistMessagesAndAwaitTermination(Path)}，
 * 父测试仍由 JUnit 执行，子 JVM 直接进入 main，不再次发现或运行本类的测试方法。
 */
public class TestBrokerStorage {

    /**
     * 事件消息使用的 Topic。
     */
    private static final String TOPIC = "events";

    /**
     * 本类主要消费者组的名称。
     */
    private static final String SEARCH_CONSUMER_GROUP = "search";

    /**
     * 用于验证进度隔离的另一个消费者组。
     */
    private static final String AUDIT_CONSUMER_GROUP = "audit";

    /**
     * FIFO 路由测试使用的消息组。
     */
    private static final String MESSAGE_GROUP = "article-42";

    /**
     * 所有文件位于测试临时目录，不依赖开发者本机路径。
     */
    @Rule public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 正常关闭重开与独立 JVM 恢复使用同一个稳定节点名称，文件目录由每个用例单独提供。
     */
    private static final String BROKER_NAME = "broker-storage-test";

    /**
     * 独立进程完成保存后允许父测试继续观察的标记。
     */
    private static final String SAVED_SIGNAL = "BROKER_STATE_SAVED";

    /**
     * 已经由 search 组确认的消息正文。
     */
    private static final String CONFIRMED_MESSAGE_TEXT = "confirmed";

    /**
     * 已保存但尚未确认的消息正文。
     */
    private static final String PENDING_MESSAGE_TEXT = "pending";

    /**
     * 父测试的整体超时；main 没有 JUnit 超时，由父测试通过进程工具等待和终止。
     */
    private static final long PROCESS_TIMEOUT_MILLIS = 60_000;

    /**
     * 等待输出、退出和存储目录锁释放的阶段上限。
     */
    private static final Duration PROCESS_WAIT = Duration.ofSeconds(10);

    /**
     * 轮询实际文件锁状态的间隔，不用一次固定睡眠替代锁释放检查。
     */
    private static final Duration LOCK_CHECK_INTERVAL = Duration.ofMillis(10);

    // ==================== 磁盘职责：先看正文与消费进度怎样分开保存 ====================

    /**
     * 发送、领取和确认复用同一份进度；正文走日志，元数据走检查点，不向客户端暴露文件路径。
     */
    @Test
    public void testDiskMessageFlowSeparatesRecordsAndProgress() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);

        // 1. 为本次实验创建独立磁盘目录，配置 Broker 和主题订阅。
        Path directory = temporary.newFolder().toPath();
        try (MessageStore store = new DefaultMessageStore(directory)) {
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(store)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .build();

            BrokerState workingState;
            try (BrokerController brokerController = new BrokerController(brokerConfig)) {
                workingState = store.getState();
                Message message = new Message(TOPIC, "hello 消息".getBytes(StandardCharsets.UTF_8));
                SendReceipt receipt =
                        brokerController.getSendMessageProcessor().sendMessage(message);

                // 2. 按队列索引从日志读回原消息；消费进度仍引用同一工作对象，不比较解码对象的身份。
                StoredMessage storedMessage =
                        store.getMessage(receipt.getMessageQueue(), receipt.getOffset());
                assertEquals(message, storedMessage.getMessage());
                assertEquals(
                        storedMessage,
                        store.getMessage(receipt.getMessageQueue(), receipt.getOffset()));
                assertSame(workingState, store.getState());
                byte[] expectedBody = message.getBody();
                byte[] externalBody = storedMessage.getMessage().getBody();
                externalBody[0] = 0;
                assertArrayEquals(expectedBody, storedMessage.getMessage().getBody());
                MessageConsumeProgress messageConsumeProgress =
                        workingState.getGroup2Deliveries().get(SEARCH_CONSUMER_GROUP).get(0);
                assertEquals(0, messageConsumeProgress.getDeliveryAttempt());

                MessageView messageView =
                        brokerController
                                .getPopMessageProcessor()
                                .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                                .get(0);

                // 3. 领取直接更新同一份进度；确认记录保留准确令牌，但不保存进程内领取期限。
                assertEquals(receipt.getMessageId(), messageView.getMessageId());
                assertEquals(message, messageView.getMessage());
                assertEquals(1, messageConsumeProgress.getDeliveryAttempt());
                brokerController
                        .getAckMessageProcessor()
                        .ackMessage(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
                assertTrue(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
                assertTrue(messageConsumeProgress.isAcknowledged());
                assertEquals(
                        messageView.getReceiptHandle().getDeliveryId(),
                        messageConsumeProgress.getAcknowledgedDeliveryId());
                assertSame(
                        messageConsumeProgress,
                        store.getState().getGroup2Deliveries().get(SEARCH_CONSUMER_GROUP).get(0));
            }

            // 4. 关闭释放消息集合；磁盘日志与检查点继续保留，不依赖已关闭的 Broker 恢复数据。
            assertTrue(workingState.getQueues().isEmpty());
            assertTrue(workingState.getGroup2Deliveries().isEmpty());
            assertThrows(IllegalStateException.class, store::getState);
        }
        String persisted = Files.readString(directory.resolve("checkpoint.json"));
        assertFalse(persisted.contains("availableAt"));
        assertFalse(persisted.contains("lastRequestFailure"));
        assertFalse(persisted.contains("receiptHandle"));
        assertTrue(Files.readString(directory.resolve("checkpoint.json")).contains("acknowledged"));
    }

    /**
     * 正文分段追加，索引丢失可重建；关闭释放运行数据，但磁盘保留原位置和消息。
     */
    @Test
    public void testCommitLogSegmentsAndConsumeQueueRecoverFromDisk() throws Exception {
        Path directory = temporary.newFolder().toPath();
        MessageStoreConfig storeConfig =
                MessageStoreConfig.builder()
                        .storePathRootDir(directory)
                        .mappedFileSizeCommitLog(1024)
                        .build();
        DefaultMessageStore messageStore = new DefaultMessageStore(storeConfig);
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).build();
        SubscriptionGroupConfig groupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topic(topicConfig)
                        .consumerGroup(groupConfig)
                        .build();
        List<SendReceipt> receiptList = new ArrayList<>();
        byte[] body = "消息你好".repeat(8).getBytes(StandardCharsets.UTF_8);
        // 1. 三条记录足以跨段；物理字节位置与每队列 0/1/2 的逻辑 offset 分开保存。
        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            for (int i = 0; i < 3; i++) {
                receiptList.add(
                        brokerController
                                .getSendMessageProcessor()
                                .sendMessage(new Message(TOPIC, body)));
            }
            assertEquals(
                    List.of(0L, 1L, 2L), receiptList.stream().map(SendReceipt::getOffset).toList());
        }
        try (var files = Files.list(directory.resolve("commitlog"))) {
            assertTrue(files.count() > 1);
        }
        String checkpoint = Files.readString(directory.resolve("checkpoint.json"));
        assertFalse(checkpoint.contains("\"body\""));
        assertTrue(checkpoint.contains("commitLogOffset"));
        // JSON codec 也必须拒绝小数冒充 byte；损坏正文不能被恢复流程静默覆盖。
        Path firstLog;
        try (var files = Files.list(directory.resolve("commitlog"))) {
            firstLog = files.sorted().findFirst().orElseThrow();
        }
        String validLog = Files.readString(firstLog);
        String malformedLog =
                validLog.replaceFirst("(\"body\"\\s*:\\s*\\[\\s*)-?\\d+", "$1" + "0.5");
        assertNotEquals(validLog, malformedLog);
        assertEquals(
                validLog.getBytes(StandardCharsets.UTF_8).length,
                malformedLog.getBytes(StandardCharsets.UTF_8).length);
        Files.writeString(firstLog, malformedLog);
        assertThrows(IllegalStateException.class, () -> new BrokerController(brokerConfig));
        assertEquals(malformedLog, Files.readString(firstLog));
        Files.writeString(firstLog, validLog);
        // 检查点若错误缩短日志边界但仍引用原消息，必须拒绝，不能先截断正文。
        List<Path> logFileList;
        try (var files = Files.list(directory.resolve("commitlog"))) {
            logFileList = files.sorted().toList();
        }
        Map<Path, byte[]> originalLogMap = new LinkedHashMap<>();
        for (Path file : logFileList) {
            originalLogMap.put(file, Files.readAllBytes(file));
        }
        JsonObject corrupted = new Gson().fromJson(checkpoint, JsonObject.class);
        corrupted.addProperty("commitLogOffset", 0);
        String damagedCheckpoint = new Gson().toJson(corrupted);
        Files.writeString(directory.resolve("checkpoint.json"), damagedCheckpoint);
        assertThrows(IllegalStateException.class, () -> new BrokerController(brokerConfig));
        for (Path file : logFileList) {
            assertArrayEquals(originalLogMap.get(file), Files.readAllBytes(file));
        }
        assertEquals(damagedCheckpoint, Files.readString(directory.resolve("checkpoint.json")));
        Files.writeString(directory.resolve("checkpoint.json"), checkpoint);
        // 崩溃留下的未提交半条 JSON 不进入消费队列；恢复通过全部校验后才丢弃该尾部。
        Files.writeString(
                logFileList.get(logFileList.size() - 1), "{partial", StandardOpenOption.APPEND);
        // 2. ConsumeQueue 是派生索引，删除索引文件后从已提交 CommitLog 重建，不清空正文。
        try (var files = Files.walk(directory.resolve("consumequeue"))) {
            for (Path file : files.filter(Files::isRegularFile).toList()) {
                Files.delete(file);
            }
        }
        try (BrokerController reopened = new BrokerController(brokerConfig)) {
            for (Path file : logFileList) {
                assertArrayEquals(originalLogMap.get(file), Files.readAllBytes(file));
            }
            assertEquals(3, reopened.getStoredMessageCount());
            for (SendReceipt receipt : receiptList) {
                assertArrayEquals(body, reopened.readStoredMessage(receipt).getBody());
            }
            List<MessageView> messageViewList =
                    reopened.getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, receiptList.get(0).getMessageQueue(), 3);
            assertEquals(3, messageViewList.size());
            for (MessageView messageView : messageViewList) {
                reopened.getAckMessageProcessor()
                        .ackMessage(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
            }
        }
        // 3. 再次恢复保留确认进度，不重复交付已确认消息；正文依然可查。
        try (BrokerController reopened = new BrokerController(brokerConfig)) {
            assertTrue(
                    reopened.getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, receiptList.get(0).getMessageQueue(), 3)
                            .isEmpty());
            assertEquals(3, reopened.getStoredMessageCount());
        }
    }

    // ==================== 基本恢复：正文、组进度、容量与网络确认 ====================

    /**
     * 磁盘保存原编号、任意字节正文、组间进度和队列轮询位置。
     */
    @Test
    public void testRestartRestoresMessagesGroupsAndNextQueue() throws Exception {
        Path directory = temporary.newFolder().toPath();
        TopicConfig twoQueueTopicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(2)
                        .build();
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .topic(twoQueueTopicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .messageStore(messageStore)
                        .build();
        SendReceipt sendReceipt1;
        ReceiptHandle acknowledgedHandle;

        // 1. search 确认第一条，audit 尚未消费；两组共享正文但不共享确认结果。
        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            sendReceipt1 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {0, -1, 42}));
            brokerController
                    .getSendMessageProcessor()
                    .sendMessage(new Message(TOPIC, "第二条".getBytes(StandardCharsets.UTF_8)));
            brokerController
                    .getSendMessageProcessor()
                    .sendMessage(new Message(TOPIC, "第三条".getBytes(StandardCharsets.UTF_8)));
            MessageView messageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 1)
                            .get(0);
            acknowledgedHandle = messageView.getReceiptHandle();
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, acknowledgedHandle);
        }

        // 2. 重启不重新生成编号，search 跳过已确认消息，audit 仍可消费它。
        try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
            assertEquals(3, brokerController1.getStoredMessageCount());
            assertArrayEquals(
                    new byte[] {0, -1, 42},
                    brokerController1.readStoredMessage(sendReceipt1).getBody());
            assertTrue(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, sendReceipt1));
            assertFalse(brokerController1.isAcknowledged(AUDIT_CONSUMER_GROUP, sendReceipt1));
            brokerController1
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, acknowledgedHandle);
            assertEquals(
                    sendReceipt1.getMessageId(),
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(AUDIT_CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 1)
                            .get(0)
                            .getMessageId());
            assertEquals(
                    1,
                    brokerController1
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, "第四条".getBytes(StandardCharsets.UTF_8)))
                            .getMessageQueue()
                            .getQueueId());
        }
    }

    /**
     * 已确认正文也占用容量；重启恢复统计，不能绕过原容量限制。
     */
    @Test
    public void testRestartRestoresCapacityAccounting() throws Exception {
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore = new DefaultMessageStore(temporary.newFolder().toPath());

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .messageStore(messageStore)
                        .capacity(1)
                        .build();
        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(TOPIC, "保留正文".getBytes(StandardCharsets.UTF_8)));
            MessageView messageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .get(0);
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
        }
        try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            brokerController1
                                    .getSendMessageProcessor()
                                    .sendMessage(
                                            new Message(
                                                    TOPIC,
                                                    "不能越过容量".getBytes(StandardCharsets.UTF_8))));
            assertEquals(1, brokerController1.getStoredMessageCount());
        }
    }

    /**
     * 客户端 API 不变，经 gRPC 确认后重启，磁盘中的消费状态仍然有效。
     */
    @Test
    public void testGrpcAcknowledgementSurvivesServerRestart() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);

        DefaultMessageStore messageStore = new DefaultMessageStore(temporary.newFolder().toPath());

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();
        SendReceipt receipt;

        // 1. 正常网络调用，客户端不需要知道服务端的磁盘路径与 JSON 编码。
        try (BrokerController brokerController = new BrokerController(brokerConfig);
                GrpcServer grpcServer = new GrpcServer(brokerController, 0)) {
            grpcServer.start();
            try (ClientManager clientManager =
                    BrokerGrpcUtils.createClientManager(
                            Duration.ofSeconds(5),
                            new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
                Producer clientManagerProducer = new ProducerImpl(clientManager);
                receipt =
                        clientManagerProducer.send(
                                new Message(TOPIC, "经 TCP 保存和确认".getBytes(StandardCharsets.UTF_8)));
                MessageView messageView =
                        clientManager
                                .receive(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024)
                                .get(0);
                clientManager.acknowledge(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
            }
        }

        // 2. 用相同目录重建 Broker，确认结果恢复，而不是只恢复正文。
        try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
            assertTrue(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
            assertTrue(
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .isEmpty());
        }
    }

    // ==================== 消费状态恢复：旧凭据、顺序、延迟与死信 ====================

    /**
     * 未确认领取重启后失效；FIFO 先重投旧消息，再处理同队列后续消息。
     */
    @Test
    public void testRestartInvalidatesOldHandleAndPreservesFifoOrder() throws Exception {
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore = new DefaultMessageStore(temporary.newFolder().toPath());

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .messageStore(messageStore)
                        .build();
        ReceiptHandle oldHandle;
        SendReceipt sendReceipt1;

        // 1. 领取第一条但不确认，第二条在同一队列等待。
        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            sendReceipt1 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {1}, MESSAGE_GROUP));
            brokerController
                    .getSendMessageProcessor()
                    .sendMessage(new Message(TOPIC, new byte[] {2}, MESSAGE_GROUP));
            oldHandle =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 1)
                            .get(0)
                            .getReceiptHandle();
        }

        // 2. 不等待旧进程的 nanoTime 期限，重启后重新领取；次数递增，旧凭据不能确认。
        try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
            assertThrows(
                    ProxyException.class,
                    () ->
                            brokerController1
                                    .getAckMessageProcessor()
                                    .ackMessage(SEARCH_CONSUMER_GROUP, oldHandle));
            MessageView messageView =
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 1)
                            .get(0);
            assertEquals(sendReceipt1.getMessageId(), messageView.getMessageId());
            assertEquals(2, messageView.getDeliveryAttempt());
            assertNotEquals(oldHandle, messageView.getReceiptHandle());
            assertTrue(
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 1)
                            .isEmpty());
            brokerController1
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
            assertArrayEquals(
                    new byte[] {2},
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 1)
                            .get(0)
                            .getMessage()
                            .getBody());
        }
    }

    /**
     * 等待过半后重启，仍按原首次投递时刻放行，而不是从重启时重新等待十秒。
     * <p>只在开始时读取一次当前毫秒时间，随后两个 Broker 都读取同一个可控时钟；
     * 不依赖固定日历日期，也不等待真实时间流逝。
     * {@link Message#scheduled(String, byte[], Instant)} 保存首次投递时刻，
     * {@link BrokerController#runDelayedMessageReleaseTask()} 按可控时钟检查是否到期。
     */
    @Test
    public void testRestartPreservesFirstDeliveryTime() throws Exception {
        // 1. 当前时间只作为本次案例的起点；后续只推进 millisAtomicLong，不再读取真实时间。
        long startMillis = System.currentTimeMillis();
        AtomicLong millisAtomicLong = new AtomicLong(startMillis);
        Duration initialDelay = Duration.ofSeconds(10);
        Instant deliveryTime = Instant.ofEpochMilli(startMillis).plus(initialDelay);
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore = new DefaultMessageStore(temporary.newFolder().toPath());

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .messageStore(messageStore)
                        .build();
        SendReceipt receipt;

        // 2. 保存相对起点十秒后首次可领取的消息，确认未到期便关闭 Broker。
        try (BrokerController brokerController =
                new BrokerController(brokerConfig, () -> 0L, millisAtomicLong::get)) {
            receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(Message.scheduled(TOPIC, new byte[] {1}, deliveryTime));
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .isEmpty());
        }

        // 3. 等待时间过半再重启；保存的时刻不变，也不能因为重启就提前放行。
        millisAtomicLong.set(startMillis + initialDelay.dividedBy(2).toMillis());
        try (BrokerController brokerController1 =
                new BrokerController(brokerConfig, () -> 0L, millisAtomicLong::get)) {
            assertEquals(
                    Long.valueOf(deliveryTime.toEpochMilli()),
                    brokerController1.readStoredMessage(receipt).getDeliveryTimestamp());
            assertTrue(
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .isEmpty());

            // 4. 在原定时刻前一毫秒检查，恢复后的消息仍不能领取。
            millisAtomicLong.set(deliveryTime.minusMillis(1).toEpochMilli());
            brokerController1.runDelayedMessageReleaseTask();
            assertTrue(
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .isEmpty());

            // 5. 到原定时刻便首次放行；若从重启时重新计时，此时就无法领到这条消息。
            millisAtomicLong.set(deliveryTime.toEpochMilli());
            brokerController1.runDelayedMessageReleaseTask();
            MessageView messageView =
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .get(0);
            assertEquals(receipt.getMessageId(), messageView.getMessageId());
            assertEquals(1, messageView.getDeliveryAttempt());
        }
    }

    /**
     * 两条延迟消息的完整成功路径：late 先保存到位置 0（二十秒），early 后保存到位置 1（十秒）。
     * <p>本组在二十秒后才首次领取，没有确认、占用或重试干扰；Broker 按 [1,0] 返回 early、late。
     * 本测试额外在首次领取前重开 Broker，验证恢复不会把清单重排为 [0,1]；普通领取不要求先重启。
     * 时刻来自注入的可控毫秒时钟，直接推进到十秒/二十秒，不依赖运行当天日期，也不实际等待二十秒。
     * <p>点击链路：{@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)} → {@link MessageStore#putMessage(MessageQueue, Message)}
     * → {@link MessageStore#makeAvailableAt(SendReceipt, Long, long)} → {@link BrokerController#runDelayedMessageReleaseTask()}
     * → {@link MessageStore#releaseDueMessages(long)} → {@link MessageStore#readyOffsets(MessageQueue)}
     * → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int)} → {@link MessageStore#getMessage(MessageQueue, long)}
     * → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage(String, ReceiptHandle)}。
     * <p>最后确认两条，再次领取为空，但原消息和 [1,0] 仍保留。测试直接调用 Broker 为了逐步核对存储；
     * 应用使用 PushConsumer 时由 SDK 执行业务结果处理和 Ack，不需要照抄测试中的手动确认。
     */
    @Test
    public void testRestartPreservesReleasedMessageOrder() throws Exception {
        AtomicLong millisAtomicLong = new AtomicLong(1_000_000);
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore = new DefaultMessageStore(temporary.newFolder().toPath());

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .messageStore(messageStore)
                        .build();
        SendReceipt later;
        SendReceipt earlier;
        try (BrokerController brokerController =
                new BrokerController(brokerConfig, () -> 0L, millisAtomicLong::get)) {
            // 1. 先保存 late（二十秒），再保存 early（十秒）；两个保存位置分别是 0、1。
            later =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "late".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli(1_020_000)));
            earlier =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "early".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli(1_010_000)));
            assertEquals(0, later.getOffset());
            assertEquals(1, earlier.getOffset());
            assertTrue(messageStore.readyOffsets(later.getMessageQueue()).isEmpty());

            // 2. 十秒时只加 early 的保存位置 1；二十秒时再加 late 的保存位置 0，正文不换位置。
            millisAtomicLong.set(1_010_000);
            brokerController.runDelayedMessageReleaseTask();
            assertEquals(List.of(1), messageStore.readyOffsets(later.getMessageQueue()));
            millisAtomicLong.set(1_020_000);
            brokerController.runDelayedMessageReleaseTask();
            assertEquals(List.of(1, 0), messageStore.readyOffsets(later.getMessageQueue()));
            assertArrayEquals(
                    "late".getBytes(StandardCharsets.UTF_8),
                    brokerController.readStoredMessage(later).getBody());
            assertArrayEquals(
                    "early".getBytes(StandardCharsets.UTF_8),
                    brokerController.readStoredMessage(earlier).getBody());
        }

        // 3. 重开后清单仍是 [1,0]。两条都未被领取，Broker 按清单值返回 early、late。
        try (BrokerController brokerController1 =
                new BrokerController(brokerConfig, () -> 0L, millisAtomicLong::get)) {
            List<MessageView> messageViewList =
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, later.getMessageQueue(), 2);
            assertEquals(
                    List.of(earlier.getMessageId(), later.getMessageId()),
                    messageViewList.stream().map(MessageView::getMessageId).toList());
            assertEquals(
                    List.of("early", "late"),
                    messageViewList.stream()
                            .map(
                                    view ->
                                            new String(
                                                    view.getMessage().getBody(),
                                                    StandardCharsets.UTF_8))
                            .toList());
            assertEquals(
                    List.of(1L, 0L),
                    messageViewList.stream()
                            .map(view -> view.getReceiptHandle().getOffset())
                            .toList());
            assertEquals(List.of(1, 0), messageStore.readyOffsets(later.getMessageQueue()));

            // 4. 领取和确认都不删除清单里的 1；是否再返回 early 由该组的确认状态决定。
            brokerController1
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, messageViewList.get(0).getReceiptHandle());
            assertEquals(List.of(1, 0), messageStore.readyOffsets(later.getMessageQueue()));
            assertTrue(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, earlier));

            // 5. 两条都确认后，本组再次领取为空；正文、保存位置和候选清单仍然保留。
            brokerController1
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, messageViewList.get(1).getReceiptHandle());
            assertTrue(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, later));
            assertTrue(
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, later.getMessageQueue(), 2)
                            .isEmpty());
            assertEquals(List.of(1, 0), messageStore.readyOffsets(later.getMessageQueue()));
            assertEquals(2, brokerController1.getStoredMessageCount());
            assertArrayEquals(
                    "late".getBytes(StandardCharsets.UTF_8),
                    brokerController1.readStoredMessage(later).getBody());
            assertArrayEquals(
                    "early".getBytes(StandardCharsets.UTF_8),
                    brokerController1.readStoredMessage(earlier).getBody());
        }
    }

    /**
     * 普通失败上报不是 JVM 异常对象；重启后自动转死信仍可通过管理查询看到上报摘要。
     */
    @Test
    public void testRestartUsesFallbackWhenBrokerDidNotReceiveFailureDetails() throws Exception {
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        Path directory = temporary.newFolder().toPath();
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .messageStore(new DefaultMessageStore(directory))
                        .maxAttempts(1)
                        .build();
        IllegalStateException illegalStateException = new IllegalStateException("下游暂不可用");
        SendReceipt receipt;

        // 1. 监听器抛异常，SDK 通过 changeInvisibleDuration 安排再次领取，不上传异常对象；close 等本轮处理和缓存释放结束。
        try (BrokerController brokerController = new BrokerController(brokerConfig, () -> 0L);
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager clientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(2),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
                PushConsumer consumer =
                        new PushConsumerImpl(
                                clientManager,
                                TOPIC,
                                SEARCH_CONSUMER_GROUP,
                                message -> {
                                    throw illegalStateException;
                                },
                                1,
                                1)) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            receipt = clientManagerProducer.send(new Message(TOPIC, new byte[] {1}));
            consumer.start();
            assertSame(
                    illegalStateException, consumer.awaitFailure(Duration.ofSeconds(5)).getCause());
            consumer.close();
            assertFalse(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
            assertTrue(brokerController.getBrokerState().getDeadLetters().isEmpty());
        }
        String json =
                Files.readString(directory.resolve("checkpoint.json"), StandardCharsets.UTF_8);
        BrokerState saved = new Gson().fromJson(json, BrokerState.class);
        MessageConsumeProgress messageConsumeProgress =
                saved.getGroup2Deliveries().get(SEARCH_CONSUMER_GROUP).get(0);
        assertEquals(1, messageConsumeProgress.getDeliveryAttempt());

        // 2. 重启后 Broker 根据已保存的次数转死信；服务端没有收到异常摘要，只保存已知事实。
        try (BrokerController brokerController1 = new BrokerController(brokerConfig, () -> 0L);
                GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
                ClientManager clientManager1 =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(2),
                                new InetSocketAddress("127.0.0.1", grpcServer1.getPort()))) {
            assertTrue(
                    clientManager1
                            .receive(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1, 16)
                            .isEmpty());
            List<DeadLetterRecord> deadLetterList =
                    brokerController1.getBrokerState().getDeadLetters();
            assertEquals(1, deadLetterList.size());
            assertEquals(
                    BrokerController.UNREPORTED_FAILURE_DESCRIPTION,
                    deadLetterList.get(0).getFailure());
            assertEquals(receipt.getMessageQueue().getTopic(), deadLetterList.get(0).getTopic());
            assertEquals(
                    receipt.getMessageQueue().getQueueId(), deadLetterList.get(0).getQueueId());
            assertEquals(receipt.getOffset(), deadLetterList.get(0).getOffset());
            assertTrue(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
        }
    }

    /**
     * 死信保存和原消息确认仍是两步；重启恢复两步之间的状态，并拒绝缺失消费进度的检查点。
     */
    @Test
    public void testRestartRestoresDeadLetterAndRejectsMissingProgress() throws Exception {
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        Path directory = temporary.newFolder().toPath();
        Path snapshotFile = directory.resolve("checkpoint.json");
        Gson gson = new Gson();
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .messageStore(messageStore)
                        .maxAttempts(3)
                        .build();
        SendReceipt originalSendReceipt;
        String deadLetterId;

        // 1. Broker 只领取一次；模拟 SDK 本地尝试耗尽后报告 3，保存死信但尚未确认。
        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            originalSendReceipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            TOPIC,
                                            "处理失败".getBytes(StandardCharsets.UTF_8),
                                            MESSAGE_GROUP));
            MessageView messageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, originalSendReceipt.getMessageQueue(), 1)
                            .get(0);
            brokerController
                    .getSendMessageProcessor()
                    .forwardMessageToDeadLetterQueue(
                            SEARCH_CONSUMER_GROUP,
                            messageView.getReceiptHandle(),
                            brokerController.getConfig().getMaxAttempts(),
                            "数据库不可用");
            deadLetterId =
                    brokerController.getBrokerState().getDeadLetters().get(0).getDeadLetterId();
            BrokerState saved =
                    gson.fromJson(
                            Files.readString(snapshotFile, StandardCharsets.UTF_8),
                            BrokerState.class);
            assertEquals(
                    1,
                    saved.getGroup2Deliveries()
                            .get(SEARCH_CONSUMER_GROUP)
                            .get(0)
                            .getDeliveryAttempt());
            assertEquals(3, saved.getDeadLetters().get(0).getDeliveryAttempts());
            assertFalse(
                    saved.getGroup2Deliveries().get(SEARCH_CONSUMER_GROUP).get(0).isAcknowledged());
        }

        // 2. 重启后完成原记录确认，不重复创建死信；audit 保留独立进度。
        try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
            assertTrue(
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, originalSendReceipt.getMessageQueue(), 1)
                            .isEmpty());
            assertEquals(1, brokerController1.getBrokerState().getDeadLetters().size());
            assertTrue(
                    brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, originalSendReceipt));
            BrokerState restored =
                    gson.fromJson(
                            Files.readString(snapshotFile, StandardCharsets.UTF_8),
                            BrokerState.class);
            assertEquals(
                    1,
                    restored.getGroup2Deliveries()
                            .get(SEARCH_CONSUMER_GROUP)
                            .get(0)
                            .getDeliveryAttempt());
            assertEquals(3, restored.getDeadLetters().get(0).getDeliveryAttempts());
        }

        // 3. 消费进度是必需状态，不能将缺失集合误当成空库并覆盖磁盘。
        String committedState = Files.readString(snapshotFile, StandardCharsets.UTF_8);
        JsonObject damagedState = gson.fromJson(committedState, JsonObject.class);
        damagedState.remove("group2Deliveries");
        String damaged = gson.toJson(damagedState);
        Files.writeString(snapshotFile, damaged, StandardCharsets.UTF_8);
        assertThrows(IllegalArgumentException.class, () -> new BrokerController(brokerConfig));
        assertEquals(damaged, Files.readString(snapshotFile, StandardCharsets.UTF_8));

        // 4. 恢复原检查点，确认诊断和各组进度仍在，且没有为死信追加正文。
        Files.writeString(snapshotFile, committedState, StandardCharsets.UTF_8);
        try (BrokerController brokerController2 = new BrokerController(brokerConfig)) {
            assertEquals(1, brokerController2.getStoredMessageCount());
            assertEquals(
                    deadLetterId,
                    brokerController2.getBrokerState().getDeadLetters().get(0).getDeadLetterId());
            assertEquals(
                    "数据库不可用",
                    brokerController2.getBrokerState().getDeadLetters().get(0).getFailure());
            assertEquals(1, brokerController2.getUnacknowledgedMessageCount(AUDIT_CONSUMER_GROUP));
        }
    }

    /**
     * 从正式 JSON 看同一条延迟消息怎样到期、领取、失败重试、转死信，而不是保存多份正文。
     * <p>链路：{@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)} → {@link MessageStore#makeAvailableAt}
     * → {@link BrokerController#runDelayedMessageReleaseTask()} → {@link MessageStore#releaseDueMessages(long)}
     * → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int)} → {@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration}
     * → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue} → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}。
     * 每一步读取正式文件断言；日期与重试时钟分别推进，不睡眠等待十秒，也不依赖固定日历日期。
     */
    @Test
    public void testDelayReleaseAndDeadLetterChangeStateWithoutCopyingBody() throws Exception {
        // 1. 一个 DELAY 队列、两个订阅组；两次业务尝试后由后续领取扫描转死信。
        long startMillis = System.currentTimeMillis();
        AtomicLong millisAtomicLong = new AtomicLong(startMillis);
        AtomicLong nanosAtomicLong = new AtomicLong();
        Path directory = temporary.newFolder().toPath();
        Path snapshotFile = directory.resolve("checkpoint.json");
        Gson gson = new Gson();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxAttempts(2)
                        .retryDelay(Duration.ofMillis(10))
                        .messageStore(messageStore)
                        .build();
        SendReceipt later;
        SendReceipt earlier;

        try (BrokerController brokerController =
                new BrokerController(brokerConfig, nanosAtomicLong::get, millisAtomicLong::get)) {
            // 2. 先保存二十秒消息，再保存十秒消息；正文已经存在，但两个原位置都还不能领取。
            later =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "late".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli(startMillis).plusSeconds(20)));
            earlier =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "early".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli(startMillis).plusSeconds(10)));
            BrokerState savedState =
                    gson.fromJson(
                            Files.readString(snapshotFile, StandardCharsets.UTF_8),
                            BrokerState.class);
            assertEquals(0, later.getOffset());
            assertEquals(1, earlier.getOffset());
            assertEquals(2, savedState.getQueues().get(0).getMessages().size());
            assertArrayEquals(
                    "late".getBytes(StandardCharsets.UTF_8),
                    brokerController.readStoredMessage(later).getBody());
            assertArrayEquals(
                    "early".getBytes(StandardCharsets.UTF_8),
                    brokerController.readStoredMessage(earlier).getBody());
            assertTrue(savedState.getQueues().get(0).getReadyOffsets().isEmpty());
            assertTrue(savedState.getDeadLetters().isEmpty());
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, earlier.getMessageQueue(), 1)
                            .isEmpty());

            // 3. 十秒到期只新增 readyOffsets=[1]；重复检查不重复加入，放行也不增加消费次数。
            millisAtomicLong.set(startMillis + Duration.ofSeconds(10).toMillis());
            brokerController.runDelayedMessageReleaseTask();
            brokerController.runDelayedMessageReleaseTask();
            BrokerState releasedState =
                    gson.fromJson(
                            Files.readString(snapshotFile, StandardCharsets.UTF_8),
                            BrokerState.class);
            assertEquals(List.of(1), releasedState.getQueues().get(0).getReadyOffsets());
            assertEquals(
                    savedState.getQueues().get(0).getMessages(),
                    releasedState.getQueues().get(0).getMessages());
            assertEquals(
                    0,
                    releasedState
                            .getGroup2Deliveries()
                            .get(SEARCH_CONSUMER_GROUP)
                            .get(1)
                            .getDeliveryAttempt());

            // 4. search 组实际领取 offset=1 才增加次数；失败上报不复制正文，也不从 readyOffsets 移除原位置。
            MessageView messageView1 =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, earlier.getMessageQueue(), 1)
                            .get(0);
            assertEquals(earlier.getMessageId(), messageView1.getMessageId());
            brokerController
                    .getChangeInvisibleTimeProcessor()
                    .changeInvisibleDuration(
                            SEARCH_CONSUMER_GROUP,
                            messageView1.getReceiptHandle(),
                            brokerController.getConfig().getRetryDelay().toNanos());
            BrokerState retryState =
                    gson.fromJson(
                            Files.readString(snapshotFile, StandardCharsets.UTF_8),
                            BrokerState.class);
            assertEquals(
                    1,
                    retryState
                            .getGroup2Deliveries()
                            .get(SEARCH_CONSUMER_GROUP)
                            .get(1)
                            .getDeliveryAttempt());
            assertEquals(List.of(1), retryState.getQueues().get(0).getReadyOffsets());
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, earlier.getMessageQueue(), 1)
                            .isEmpty());

            // 5. 只推进重试时钟；第二次领取失败后，次数已经耗尽，但死信检查还没有被触发。
            nanosAtomicLong.addAndGet(brokerConfig.getRetryDelay().toNanos());
            MessageView messageView2 =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, earlier.getMessageQueue(), 1)
                            .get(0);
            assertEquals(2, messageView2.getDeliveryAttempt());
            assertNotEquals(messageView1.getReceiptHandle(), messageView2.getReceiptHandle());
            brokerController
                    .getChangeInvisibleTimeProcessor()
                    .changeInvisibleDuration(
                            SEARCH_CONSUMER_GROUP,
                            messageView2.getReceiptHandle(),
                            brokerController.getConfig().getRetryDelay().toNanos());
            BrokerState exhaustedState =
                    gson.fromJson(
                            Files.readString(snapshotFile, StandardCharsets.UTF_8),
                            BrokerState.class);
            assertEquals(
                    2,
                    exhaustedState
                            .getGroup2Deliveries()
                            .get(SEARCH_CONSUMER_GROUP)
                            .get(1)
                            .getDeliveryAttempt());
            assertFalse(
                    exhaustedState
                            .getGroup2Deliveries()
                            .get(SEARCH_CONSUMER_GROUP)
                            .get(1)
                            .isAcknowledged());
            assertTrue(exhaustedState.getDeadLetters().isEmpty());

            // 6. 后续领取扫描由 Broker 保存死信并确认原记录，不把消息交给业务执行第三次。
            nanosAtomicLong.addAndGet(brokerConfig.getRetryDelay().toNanos());
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, earlier.getMessageQueue(), 1)
                            .isEmpty());
            BrokerState deadLetterState =
                    gson.fromJson(
                            Files.readString(snapshotFile, StandardCharsets.UTF_8),
                            BrokerState.class);
            MessageConsumeProgress completed =
                    deadLetterState.getGroup2Deliveries().get(SEARCH_CONSUMER_GROUP).get(1);
            DeadLetterRecord deadLetter = deadLetterState.getDeadLetters().get(0);
            assertTrue(completed.isAcknowledged());
            assertEquals(2, completed.getDeliveryAttempt());
            assertEquals(deadLetter.getDeadLetterId(), completed.getDeadLetterId());
            assertEquals(SEARCH_CONSUMER_GROUP, deadLetter.getConsumerGroup());
            assertEquals(TOPIC, deadLetter.getTopic());
            assertEquals(earlier.getMessageQueue().getQueueId(), deadLetter.getQueueId());
            assertEquals(earlier.getOffset(), deadLetter.getOffset());
            assertEquals(2, deadLetter.getDeliveryAttempts());
            assertEquals(BrokerController.UNREPORTED_FAILURE_DESCRIPTION, deadLetter.getFailure());
            assertEquals(
                    savedState.getQueues().get(0).getMessages(),
                    deadLetterState.getQueues().get(0).getMessages());
            assertEquals(List.of(1), deadLetterState.getQueues().get(0).getReadyOffsets());
            assertEquals(
                    0,
                    deadLetterState
                            .getGroup2Deliveries()
                            .get(AUDIT_CONSUMER_GROUP)
                            .get(1)
                            .getDeliveryAttempt());
            assertFalse(
                    deadLetterState
                            .getGroup2Deliveries()
                            .get(AUDIT_CONSUMER_GROUP)
                            .get(1)
                            .isAcknowledged());

            // 7. 二十秒到期追加原 offset=0，得到 [1,0]；search 跳过已确认的死信原位置，只拿到 late。
            millisAtomicLong.set(startMillis + Duration.ofSeconds(20).toMillis());
            brokerController.runDelayedMessageReleaseTask();
            MessageView lateMessageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, later.getMessageQueue(), 1)
                            .get(0);
            assertEquals(later.getMessageId(), lateMessageView.getMessageId());
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, lateMessageView.getReceiptHandle());
            BrokerState completedState =
                    gson.fromJson(
                            Files.readString(snapshotFile, StandardCharsets.UTF_8),
                            BrokerState.class);
            assertEquals(List.of(1, 0), completedState.getQueues().get(0).getReadyOffsets());
            assertEquals(
                    savedState.getQueues().get(0).getMessages(),
                    completedState.getQueues().get(0).getMessages());
            assertEquals(1, completedState.getDeadLetters().size());
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, later.getMessageQueue(), 1)
                            .isEmpty());
        }

        // 8. 重开后保留相同正文、放行顺序和死信关联；其他组仍可领取早到期的消息。
        try (BrokerController brokerController1 =
                new BrokerController(brokerConfig, nanosAtomicLong::get, millisAtomicLong::get)) {
            assertEquals(2, brokerController1.getStoredMessageCount());
            assertEquals(1, brokerController1.getBrokerState().getDeadLetters().size());
            assertEquals(
                    earlier.getMessageId(),
                    brokerController1
                            .getStoredReceipt(
                                    TOPIC,
                                    earlier.getMessageQueue().getQueueId(),
                                    earlier.getOffset())
                            .getMessageId());
            assertTrue(
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, earlier.getMessageQueue(), 1)
                            .isEmpty());
            MessageView audit =
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(AUDIT_CONSUMER_GROUP, earlier.getMessageQueue(), 1)
                            .get(0);
            assertEquals(earlier.getMessageId(), audit.getMessageId());
            assertEquals(1, audit.getDeliveryAttempt());
        }
    }

    // ==================== 提交边界：只恢复成功提交的完整快照 ====================

    /**
     * 分别残留半写快照临时文件和不参与恢复的其他 JSON 文件，重开时都只读取已提交的正式数据。
     * <p>两个子场景使用不同目录，避免同时放入两种坏文件而掩盖其中一种恢复行为。
     */
    @Test
    public void testRestartIgnoresUncommittedFiles() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);

        // 1. 只有快照临时文件残留，正式快照中的消息数量保持不变。
        {
            Path directory = temporary.newFolder().toPath();
            DefaultMessageStore messageStore = new DefaultMessageStore(directory);

            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(messageStore)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .build();
            try (BrokerController brokerController = new BrokerController(brokerConfig)) {
                brokerController
                        .getSendMessageProcessor()
                        .sendMessage(new Message(TOPIC, "已经保存".getBytes(StandardCharsets.UTF_8)));
            }
            Files.writeString(directory.resolve("checkpoint.json.tmp"), "{partial");
            try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
                assertEquals(1, brokerController1.getStoredMessageCount());
            }
        }

        // 2. 目录还残留其他 JSON 文件，正式数据的消息编号和正文保持不变。
        {
            // 2.1. 正式文件保存一条消息，在同一目录另放一份无法解析的 JSON，检查恢复只认正式文件。
            Path directory = temporary.newFolder().toPath();
            DefaultMessageStore reopenedMessageStore = new DefaultMessageStore(directory);

            BrokerConfig brokerConfig1 =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(reopenedMessageStore)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .build();
            SendReceipt receipt;
            try (BrokerController brokerController2 = new BrokerController(brokerConfig1)) {
                receipt =
                        brokerController2
                                .getSendMessageProcessor()
                                .sendMessage(
                                        new Message(
                                                TOPIC, "已提交消息".getBytes(StandardCharsets.UTF_8)));
            }
            Files.writeString(directory.resolve("unrelated.json"), "unfinished operation");

            // 2.2. 重开只恢复正式文件，领取到原编号和原正文。
            try (BrokerController brokerController3 = new BrokerController(brokerConfig1)) {
                MessageView messageView =
                        brokerController3
                                .getPopMessageProcessor()
                                .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                                .get(0);
                assertEquals(receipt.getMessageId(), messageView.getMessageId());
                assertEquals(
                        new Message(TOPIC, "已提交消息".getBytes(StandardCharsets.UTF_8)),
                        messageView.getMessage());
            }
        }
    }

    /**
     * 不能保存时，不返回发送成功；实例拒绝后续操作，重启读取旧正式文件。
     */
    @Test
    public void testWriteFailureStopsBrokerWithoutOverwritingPreviousState() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);

        Path directory = temporary.newFolder().toPath();
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();
        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            // 1. 用同名目录阻止创建临时文件，稳定模拟一次真实文件写失败。
            Path blocked = directory.resolve("checkpoint.json.tmp");
            Files.createDirectory(blocked);
            assertThrows(
                    RuntimeException.class,
                    () ->
                            brokerController
                                    .getSendMessageProcessor()
                                    .sendMessage(
                                            new Message(
                                                    TOPIC,
                                                    "不能报告成功".getBytes(StandardCharsets.UTF_8))));
            assertThrows(IllegalStateException.class, brokerController::getStoredMessageCount);
            Files.delete(blocked);
        }

        // 2. 重新打开后只承认正式快照，失败发送没有被当成已保存记录。
        try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
            assertEquals(0, brokerController1.getStoredMessageCount());
        }
    }

    /**
     * 确认保存失败不得对外宣称成功；重启后仍按未确认消息处理。
     */
    @Test
    public void testFailedAcknowledgementIsRedeliveredAfterRestart() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);

        Path directory = temporary.newFolder().toPath();
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();
        SendReceipt receipt;
        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            // 1. 发送和领取已保存，仅让确认阶段的文件写失败。
            receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(TOPIC, "确认尚未保存".getBytes(StandardCharsets.UTF_8)));
            MessageView messageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .get(0);
            Path blocked = Files.createDirectory(directory.resolve("checkpoint.json.tmp"));
            assertThrows(
                    RuntimeException.class,
                    () ->
                            brokerController
                                    .getAckMessageProcessor()
                                    .ackMessage(
                                            SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle()));
            Files.delete(blocked);
        }

        // 2. 文件中仍是未确认状态，重投次数接着上次领取递增。
        try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
            assertFalse(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
            assertEquals(
                    2,
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .get(0)
                            .getDeliveryAttempt());
        }
    }

    // ==================== 打开校验：目录锁、版本与损坏快照 ====================

    /**
     * 同一目录不可被两个实例同时打开；失败实例不得释放成功实例的锁。
     */
    @Test
    public void testDirectoryLockPreventsConcurrentBrokers() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);

        Path directory = temporary.newFolder().toPath();
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);
        BrokerConfig firstBrokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController1 = new BrokerController(firstBrokerConfig)) {
            assertThrows(
                    IllegalStateException.class,
                    () -> {
                        DefaultMessageStore otherMessageStore = new DefaultMessageStore(directory);
                        BrokerConfig brokerConfig =
                                BrokerConfig.builder()
                                        .brokerName(BROKER_NAME)
                                        .messageStore(otherMessageStore)
                                        .topics(topicConfigList)
                                        .consumerGroups(consumerGroupConfigList)
                                        .build();
                        new BrokerController(brokerConfig);
                    });
            brokerController1
                    .getSendMessageProcessor()
                    .sendMessage(new Message(TOPIC, "锁冲突之后仍能保存".getBytes(StandardCharsets.UTF_8)));
        }
        DefaultMessageStore otherMessageStore = new DefaultMessageStore(directory);
        BrokerConfig reopenedBrokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(otherMessageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController reopenedBrokerController =
                new BrokerController(reopenedBrokerConfig)) {
            assertEquals(1, reopenedBrokerController.getStoredMessageCount());
        }
    }

    /**
     * 启动校验按版本、内容与配置分组；每组使用独立临时目录，失败后不覆盖正式文件。
     */
    @Test
    public void testInvalidStatesAreRejectedWithoutOverwritingFiles() throws Exception {
        // 1. 格式版本不受支持或缺失时，拒绝打开且不覆盖文件。
        {
            // 配置输入：先列出本例使用的主题与消费组订阅。
            TopicConfig topicConfig =
                    TopicConfig.builder()
                            .topicName(TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();

            List<TopicConfig> topicConfigList = List.of(topicConfig);
            SubscriptionGroupConfig searchConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(SEARCH_CONSUMER_GROUP)
                            .topic(TOPIC)
                            .build();

            List<SubscriptionGroupConfig> consumerGroupConfigList =
                    List.of(searchConsumerGroupConfig);

            // 1.1. 版本号不受支持，拒绝启动并保留原文件。
            {
                Path directory = temporary.newFolder().toPath();
                DefaultMessageStore messageStore = new DefaultMessageStore(directory);

                BrokerConfig brokerConfig1 =
                        BrokerConfig.builder()
                                .brokerName(BROKER_NAME)
                                .messageStore(messageStore)
                                .topics(topicConfigList)
                                .consumerGroups(consumerGroupConfigList)
                                .build();
                try (BrokerController brokerController = new BrokerController(brokerConfig1)) {
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(TOPIC, "旧状态".getBytes(StandardCharsets.UTF_8)));
                }
                Path file = directory.resolve("checkpoint.json");
                String validState = Files.readString(file);
                for (int unsupportedVersion : List.of(1, 2, 3, 4, 6, 999)) {
                    String unknown =
                            validState.replace(
                                    "\"formatVersion\": " + BrokerState.FORMAT_VERSION,
                                    "\"formatVersion\": " + unsupportedVersion);
                    Files.writeString(file, unknown);
                    IllegalStateException illegalStateException =
                            assertThrows(
                                    IllegalStateException.class,
                                    () -> {
                                        try (BrokerController unexpectedBroker =
                                                new BrokerController(brokerConfig1)) {
                                            fail("非法配置或状态不应被成功打开为 Broker");
                                        }
                                    });
                    assertTrue(
                            illegalStateException
                                    .getMessage()
                                    .contains(file.toAbsolutePath().toString()));
                    assertTrue(
                            illegalStateException
                                    .getMessage()
                                    .contains("实际=" + unsupportedVersion));
                    assertTrue(
                            illegalStateException
                                    .getMessage()
                                    .contains("期望=" + BrokerState.FORMAT_VERSION));
                    assertEquals(unknown, Files.readString(file));
                }

                // 非标准语法和小数不能被解析树悄悄转换成合法版本号、队列号或正文；拒绝后保留原文件。
                List<String> malformedStateList =
                        List.of(
                                validState.replaceFirst("\\{", "{ /* 非标准 JSON 注释 */"),
                                validState.replace(
                                        "\"formatVersion\": " + BrokerState.FORMAT_VERSION,
                                        "\"formatVersion\": " + BrokerState.FORMAT_VERSION + ".5"),
                                validState.replace("\"queueId\": 0", "\"queueId\": 0.5"));
                for (String malformed : malformedStateList) {
                    Files.writeString(file, malformed);
                    assertThrows(
                            IllegalStateException.class,
                            () -> {
                                try (BrokerController unexpectedBroker =
                                        new BrokerController(brokerConfig1)) {
                                    fail("非法配置或状态不应被成功打开为 Broker");
                                }
                            });
                    assertEquals(malformed, Files.readString(file));
                }

                // 校验失败必须释放目录锁；恢复原文件后，同一存储实例仍能正常打开。
                Files.writeString(file, validState);
                try (BrokerController reopenedBrokerController =
                        new BrokerController(brokerConfig1)) {
                    assertEquals(1, reopenedBrokerController.getStoredMessageCount());
                }
            }

            // 没有消费者组时也必须发现正文列表丢失，不能依赖消费进度数量不符才发现问题。
            {
                Path directory = temporary.newFolder().toPath();
                DefaultMessageStore store = new DefaultMessageStore(directory);
                long startMillis = 1_000_000L;
                TopicConfig scheduledTopicConfig =
                        TopicConfig.builder()
                                .topicName(TOPIC)
                                .messageType(MessageType.DELAY)
                                .build();
                BrokerConfig brokerConfig2 =
                        BrokerConfig.builder()
                                .brokerName(BROKER_NAME)
                                .topic(scheduledTopicConfig)
                                .messageStore(store)
                                .build();
                try (BrokerController brokerController1 =
                        new BrokerController(brokerConfig2, () -> 0L, () -> startMillis)) {
                    brokerController1
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            new byte[] {0, 1, (byte) 255},
                                            Instant.ofEpochMilli(startMillis).plusSeconds(10)));
                }
                Path file = directory.resolve("checkpoint.json");
                String committedState = Files.readString(file, StandardCharsets.UTF_8);
                Gson gson = new Gson();
                JsonObject missingMessages = gson.fromJson(committedState, JsonObject.class);
                JsonObject queue =
                        missingMessages.getAsJsonArray("queues").get(0).getAsJsonObject();
                // 未到首次时间，readyOffsets 本来就是空的；只删除 messages 就足以暴露默认空集合的问题。
                assertTrue(queue.getAsJsonArray("readyOffsets").isEmpty());
                queue.remove("messages");
                String damaged = gson.toJson(missingMessages);
                Files.writeString(file, damaged, StandardCharsets.UTF_8);
                assertThrows(
                        IllegalStateException.class,
                        () -> {
                            try (BrokerController unexpectedBroker =
                                    new BrokerController(
                                            brokerConfig2, () -> 0L, () -> startMillis)) {
                                fail("非法配置或状态不应被成功打开为 Broker");
                            }
                        });
                assertEquals(damaged, Files.readString(file, StandardCharsets.UTF_8));
                Files.writeString(file, committedState, StandardCharsets.UTF_8);
                try (BrokerController reopenedBrokerController1 =
                        new BrokerController(brokerConfig2, () -> 0L, () -> startMillis)) {
                    assertEquals(1, reopenedBrokerController1.getStoredMessageCount());
                }
            }

            // 1.2. 版本字段缺失，不能用默认版本猜测解码。
            {
                // 2.1. 先保存合法状态，再模拟文件缺少版本字段。
                Path directory = temporary.newFolder().toPath();
                DefaultMessageStore reopenedMessageStore = new DefaultMessageStore(directory);

                BrokerConfig brokerConfig3 =
                        BrokerConfig.builder()
                                .brokerName(BROKER_NAME)
                                .messageStore(reopenedMessageStore)
                                .topics(topicConfigList)
                                .consumerGroups(consumerGroupConfigList)
                                .build();
                try (BrokerController brokerController2 = new BrokerController(brokerConfig3)) {
                    brokerController2
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(TOPIC, "必须保留的状态".getBytes(StandardCharsets.UTF_8)));
                }
                Path file = directory.resolve("checkpoint.json");
                String missingVersion =
                        Files.readString(file)
                                .replace(
                                        "\"formatVersion\": " + BrokerState.FORMAT_VERSION + ",",
                                        "");
                Files.writeString(file, missingVersion);

                // 2.2. 拒绝启动，不用默认版本掩盖缺失，也不覆盖原数据。
                assertThrows(
                        IllegalStateException.class,
                        () -> {
                            try (BrokerController unexpectedBroker =
                                    new BrokerController(brokerConfig3)) {
                                fail("非法配置或状态不应被成功打开为 Broker");
                            }
                        });
                assertEquals(missingVersion, Files.readString(file));
            }
        }

        // 2. JSON 损坏或固定配置不符时，保留原文件并释放目录锁。
        {
            // 配置输入：先列出本例使用的主题与消费组订阅。
            TopicConfig topicConfig =
                    TopicConfig.builder()
                            .topicName(TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();

            List<TopicConfig> topicConfigList = List.of(topicConfig);
            SubscriptionGroupConfig searchConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(SEARCH_CONSUMER_GROUP)
                            .topic(TOPIC)
                            .build();

            List<SubscriptionGroupConfig> consumerGroupConfigList =
                    List.of(searchConsumerGroupConfig);

            Path directory = temporary.newFolder().toPath();
            Path file = directory.resolve("checkpoint.json");
            Files.writeString(file, "{broken");
            assertThrows(
                    IllegalStateException.class,
                    () -> {
                        DefaultMessageStore messageStore = new DefaultMessageStore(directory);
                        BrokerConfig brokerConfig =
                                BrokerConfig.builder()
                                        .brokerName(BROKER_NAME)
                                        .messageStore(messageStore)
                                        .topics(topicConfigList)
                                        .consumerGroups(consumerGroupConfigList)
                                        .build();
                        new BrokerController(brokerConfig);
                    });
            assertEquals("{broken", Files.readString(file));

            // 2.1. 明确移除测试制造的损坏文件，建立一份有效状态。
            Files.delete(file);
            DefaultMessageStore messageStore = new DefaultMessageStore(directory);
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(messageStore)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .build();

            try (BrokerController brokerController3 = new BrokerController(brokerConfig)) {
                brokerController3
                        .getSendMessageProcessor()
                        .sendMessage(new Message(TOPIC, "不能丢失".getBytes(StandardCharsets.UTF_8)));
            }
            String saved = Files.readString(file);

            // 2.2. 更换主题、队列数量或消费组都拒绝，并且保持原文件不变。
            TopicConfig otherTopicConfig =
                    TopicConfig.builder()
                            .topicName("other")
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();

            DefaultMessageStore changedTopicMessageStore = new DefaultMessageStore(directory);
            BrokerConfig otherTopicBrokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .topic(otherTopicConfig)
                            .consumerGroup(searchConsumerGroupConfig)
                            .messageStore(changedTopicMessageStore)
                            .build();
            TopicConfig twoQueueTopicConfig =
                    TopicConfig.builder()
                            .topicName(TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(2)
                            .build();
            DefaultMessageStore changedQueueMessageStore = new DefaultMessageStore(directory);
            BrokerConfig changedQueueBrokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .topic(twoQueueTopicConfig)
                            .consumerGroup(searchConsumerGroupConfig)
                            .messageStore(changedQueueMessageStore)
                            .build();

            SubscriptionGroupConfig newConsumerGroupConfig =
                    SubscriptionGroupConfig.builder().groupName("new").topic(TOPIC).build();
            DefaultMessageStore changedGroupMessageStore = new DefaultMessageStore(directory);
            BrokerConfig changedGroupBrokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .topic(topicConfig)
                            .consumerGroup(searchConsumerGroupConfig)
                            .consumerGroup(newConsumerGroupConfig)
                            .messageStore(changedGroupMessageStore)
                            .build();

            for (BrokerConfig invalid :
                    List.of(
                            otherTopicBrokerConfig,
                            changedQueueBrokerConfig,
                            changedGroupBrokerConfig)) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> {
                            try (BrokerController unexpectedBroker =
                                    new BrokerController(invalid)) {
                                fail("非法配置或状态不应被成功打开为 Broker");
                            }
                        });
                assertEquals(saved, Files.readString(file));
            }
            DefaultMessageStore restoredMessageStore = new DefaultMessageStore(directory);
            BrokerConfig restoredBrokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(restoredMessageStore)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .build();

            try (BrokerController brokerController4 = new BrokerController(restoredBrokerConfig)) {
                assertEquals(1, brokerController4.getStoredMessageCount());
            }
        }
    }

    // ==================== 运行期故障：发现正式文件丢失或损坏 ====================

    /**
     * 沿运行期读取检查正式文件丢失与损坏；两种故障都不能退回空库或内存。
     */
    @Test
    public void testCommittedFileFailuresStopBroker() throws Exception {
        // 1. 已提交的正式文件丢失时，运行中的 Broker 停止操作。
        {
            // 配置输入：先列出本例使用的主题与消费组订阅。
            TopicConfig topicConfig =
                    TopicConfig.builder()
                            .topicName(TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();

            List<TopicConfig> topicConfigList = List.of(topicConfig);
            SubscriptionGroupConfig searchConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(SEARCH_CONSUMER_GROUP)
                            .topic(TOPIC)
                            .build();

            List<SubscriptionGroupConfig> consumerGroupConfigList =
                    List.of(searchConsumerGroupConfig);

            // 1.1. 发送成功后，模拟外部误删正式文件；不是一个新建的空目录。
            Path directory = temporary.newFolder().toPath();
            DefaultMessageStore messageStore = new DefaultMessageStore(directory);
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(messageStore)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .build();

            try (BrokerController brokerController = new BrokerController(brokerConfig)) {
                SendReceipt receipt =
                        brokerController
                                .getSendMessageProcessor()
                                .sendMessage(
                                        new Message(
                                                TOPIC,
                                                "成功修改须保存到磁盘".getBytes(StandardCharsets.UTF_8)));
                Files.delete(directory.resolve("checkpoint.json"));

                // 2. 读取必须报错，后续发送也失败，不能返回缓存正文或覆盖成空库。
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                brokerController
                                        .getPopMessageProcessor()
                                        .receiveMessage(
                                                SEARCH_CONSUMER_GROUP,
                                                receipt.getMessageQueue(),
                                                1));
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                brokerController
                                        .getSendMessageProcessor()
                                        .sendMessage(
                                                new Message(
                                                        TOPIC,
                                                        "不能继续追加"
                                                                .getBytes(
                                                                        StandardCharsets.UTF_8))));
                assertFalse(Files.exists(directory.resolve("checkpoint.json")));
            }
        }

        // 2. 正式文件损坏时，下一次读取立即报告故障，不用内存副本掩盖。
        {
            // 配置输入：先列出本例使用的主题与消费组订阅。
            TopicConfig topicConfig =
                    TopicConfig.builder()
                            .topicName(TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();

            List<TopicConfig> topicConfigList = List.of(topicConfig);
            SubscriptionGroupConfig searchConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(SEARCH_CONSUMER_GROUP)
                            .topic(TOPIC)
                            .build();

            List<SubscriptionGroupConfig> consumerGroupConfigList =
                    List.of(searchConsumerGroupConfig);

            // 2.1. Broker 尚未关闭时破坏文件，验证运行期文件属性检查不会用工作状态掩盖外部改写。
            Path directory = temporary.newFolder().toPath();
            DefaultMessageStore messageStore = new DefaultMessageStore(directory);
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(messageStore)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .build();

            try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
                SendReceipt receipt =
                        brokerController1
                                .getSendMessageProcessor()
                                .sendMessage(
                                        new Message(
                                                TOPIC,
                                                "外部改写不能掩盖".getBytes(StandardCharsets.UTF_8)));
                Files.writeString(directory.resolve("checkpoint.json"), "invalid json");

                // 2. 领取立即失败；close 不把内存状态写回覆盖现场。
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                brokerController1
                                        .getPopMessageProcessor()
                                        .receiveMessage(
                                                SEARCH_CONSUMER_GROUP,
                                                receipt.getMessageQueue(),
                                                1));
            }
            assertEquals("invalid json", Files.readString(directory.resolve("checkpoint.json")));
        }
    }

    // ==================== 未正常关闭就结束 JVM：仍属于同一组存储恢复实验 ====================

    /**
     * 独立 JVM 保存两条消息并确认第一条，未关闭 Broker 就被终止；父测试重新打开文件核对结果。
     * <ol>
     *   <li>{@link JavaProcessUtils#createCommand(Class, List)} 组装 java、类路径、本类名和目录参数。</li>
     *   <li>{@link ProcessInstance#start(List)} 创建操作系统进程，Java 启动器调用本类的
     *       {@link #main(String[])}，再进入 {@link #persistMessagesAndAwaitTermination(Path)}。</li>
     *   <li>父测试等待保存标记并检查目录锁；强制终止后通过
     *       {@link FileLockUtils#awaitLockAvailable(Path, Duration, Duration)} 等待锁可用，再读取原文件。</li>
     * </ol>
     * <p>
     * TODO:ProcessInstance 只执行命令，不会把当前 JVM 的方法自动搬到另一个 JVM。
     *  Java 启动器进入 {@link #main(String[])}，再由它调用普通静态保存方法；
     *  {@link Test} 只用于父 JVM 的测试发现，不是普通方法在子 JVM 中执行的条件。
     *  {@link org.junit.runner.JUnitCore#main(String[])} 是另一种由测试框架提供 main 的启动方式，
     *  本保存任务不需要测试发现，因此直接使用本类入口。
     */
    @Test(timeout = PROCESS_TIMEOUT_MILLIS)
    public void testForcedProcessTerminationPreservesMessagesAndAcknowledgements()
            throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);

        // 1. 使用带空格的临时目录；子 JVM 直接运行本类的 main，只接收目录路径。
        Path directory = temporary.newFolder("crash recovery data").toPath();
        List<String> commandList =
                JavaProcessUtils.createCommand(
                        TestBrokerStorage.class, List.of(directory.toString()));
        try (ProcessInstance brokerProcess = ProcessInstance.start(commandList)) {
            // 2. 等子进程完成两次发送和第一次确认；收到标记后才安排强制终止。
            brokerProcess.awaitOutput(SAVED_SIGNAL, PROCESS_WAIT);

            // 3. 此时写入进程还活着并持有目录锁；父进程不能同时打开同一份存储。
            assertThrows(
                    IllegalStateException.class,
                    () -> {
                        DefaultMessageStore messageStore = new DefaultMessageStore(directory);
                        BrokerConfig brokerConfig =
                                BrokerConfig.builder()
                                        .brokerName(BROKER_NAME)
                                        .messageStore(messageStore)
                                        .topics(topicConfigList)
                                        .consumerGroups(consumerGroupConfigList)
                                        .build();
                        new BrokerController(brokerConfig);
                    });

            // 4. 不请求 Broker.close，直接终止子 JVM，再等待操作系统释放真实文件锁。
            assertTrue("保存完成后的 Broker 应仍在等待父测试结束它", brokerProcess.isAlive());
            brokerProcess.terminateForcibly(PROCESS_WAIT);
            assertFalse(brokerProcess.isAlive());
            FileLockUtils.awaitLockAvailable(
                    directory.resolve("broker.lock"), PROCESS_WAIT, LOCK_CHECK_INTERVAL);

            // 5. 父进程创建全新存储对象：先核对原记录，再按消费者组检查哪些消息还可领取。
            DefaultMessageStore messageStore = new DefaultMessageStore(directory);

            BrokerConfig brokerConfig1 =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(messageStore)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .build();
            try (BrokerController brokerController = new BrokerController(brokerConfig1)) {
                assertEquals(2, brokerController.getStoredMessageCount());
                assertEquals(
                        1, brokerController.getUnacknowledgedMessageCount(SEARCH_CONSUMER_GROUP));

                // 本例只有一个队列，子进程的两次发送依次占偏移 0、1；按存储位置读取不受确认状态过滤。
                MessageQueue messageQueue = brokerController.getMessageQueues(TOPIC).get(0);
                MessageStore store = brokerConfig1.getMessageStore();
                StoredMessage confirmed = store.getMessage(messageQueue, 0);
                StoredMessage pending = store.getMessage(messageQueue, 1);
                assertEquals(
                        CONFIRMED_MESSAGE_TEXT,
                        new String(confirmed.getMessage().getBody(), StandardCharsets.UTF_8));
                assertEquals(
                        PENDING_MESSAGE_TEXT,
                        new String(pending.getMessage().getBody(), StandardCharsets.UTF_8));
                assertTrue(
                        brokerController.isAcknowledged(
                                SEARCH_CONSUMER_GROUP,
                                new SendReceipt(confirmed.getMessageId(), messageQueue, 0)));
                assertFalse(
                        brokerController.isAcknowledged(
                                SEARCH_CONSUMER_GROUP,
                                new SendReceipt(pending.getMessageId(), messageQueue, 1)));

                // 消费者领取走组进度：第一条正文仍在，但 search 组只会领到未确认的第二条。
                List<MessageView> messageViewList =
                        brokerController
                                .getPopMessageProcessor()
                                .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 2);
                assertEquals(1, messageViewList.size());
                assertEquals(pending.getMessageId(), messageViewList.get(0).getMessageId());
                assertEquals(
                        PENDING_MESSAGE_TEXT,
                        new String(
                                messageViewList.get(0).getMessage().getBody(),
                                StandardCharsets.UTF_8));
            }
        }
    }

    /**
     * 独立进程的启动失败按存储初始化与入口参数两组检查，父测试不把启动失败当作恢复成功。
     */
    @Test(timeout = 2 * PROCESS_TIMEOUT_MILLIS)
    public void testProcessStartupFailuresAreReportedBeforeRecovery() throws Exception {
        // 1. 存储初始化失败时，子进程报告原始错误，不报告保存成功。
        {
            // 1.1. 用普通文件冒充存储目录，让子进程在真实的文件存储初始化处失败。
            Path invalidDirectory = temporary.newFile("not-a-directory").toPath();
            List<String> commandList =
                    JavaProcessUtils.createCommand(
                            TestBrokerStorage.class, List.of(invalidDirectory.toString()));
            try (ProcessInstance brokerProcess = ProcessInstance.start(commandList)) {
                // 2. 子进程的 main 无法发出保存标记，父测试取得异常日志，不继续终止和恢复。
                IOException ioException =
                        assertThrows(
                                IOException.class,
                                () -> brokerProcess.awaitOutput(SAVED_SIGNAL, PROCESS_WAIT));
                assertTrue(ioException.getMessage().contains(SAVED_SIGNAL));
                assertTrue(
                        ioException
                                .getMessage()
                                .contains(invalidDirectory.getFileName().toString()));
                assertEquals(1, brokerProcess.awaitExit(PROCESS_WAIT));
            }
        }

        // 2. 缺少目录参数时，入口在创建 Broker 之前报告用法错误。
        {
            // 2.1. 启动真实的 Java 入口，但故意不提供必需的存储目录参数。
            List<String> commandList =
                    JavaProcessUtils.createCommand(TestBrokerStorage.class, List.of());
            try (ProcessInstance brokerProcess = ProcessInstance.start(commandList)) {
                // 2. main 在创建 Broker 前拒绝参数；等待标记时应取得错误诊断与失败退出码。
                IOException ioException1 =
                        assertThrows(
                                IOException.class,
                                () -> brokerProcess.awaitOutput(SAVED_SIGNAL, PROCESS_WAIT));
                assertTrue(ioException1.getMessage().contains("存储目录参数"));
                assertTrue(ioException1.getMessage().contains(TestBrokerStorage.class.getName()));
                assertEquals(1, brokerProcess.awaitExit(PROCESS_WAIT));
            }
        }
    }

    // ==================== 子 JVM 的入口与保存操作：普通方法，不参与 JUnit 测试发现 ====================

    /**
     * 独立 JVM 的 Java 入口，只校验目录参数并执行保存操作，不运行本类的测试方法。
     * <p>调用链：父测试的 {@link JavaProcessUtils#createCommand(Class, List)}
     * → {@link ProcessInstance#start(List)} → 新进程的 Java 启动器 → 本方法
     * → {@link #persistMessagesAndAwaitTermination(Path)}。
     * <p>
     * TODO:main 是新 JVM 中的程序入口，不是创建进程的方法，也不是 JUnit 测试。
     *  直接运行本类不会构造 TestBrokerStorage 对象，因此不会执行 TemporaryFolder Rule 或再次启动父测试。
     *
     * @param arguments 只接收一个存储目录路径；父测试通过参数列表保留路径中的空格
     * @throws Exception 参数无效、存储初始化或保存失败；未捕获异常由 Java 启动流程报告并以非零码退出
     */
    public static void main(String[] arguments) throws Exception {
        // 1. 在创建存储对象前校验参数，缺参时报告用法，而不是猜测默认目录。
        if (arguments.length != 1 || arguments[0].isBlank()) {
            throw new IllegalArgumentException(
                    "用法：" + TestBrokerStorage.class.getName() + " <存储目录>；必须提供一个非空的存储目录参数");
        }

        // 2. 普通静态方法由 main 直接调用，无需 Test 注解或另一个测试执行类。
        persistMessagesAndAwaitTermination(Path.of(arguments[0]));
    }

    /**
     * 在当前子 JVM 保存两条消息、确认第一条，然后等待父进程强制终止。
     * <p>本方法由 {@link #main(String[])} 直接调用；目录由父测试创建，Broker 与存储实例在子 JVM 新建。
     * {@link Reference#reachabilityFence(Object)} 保持 Broker 及原生文件通道在等待期间可达，
     * 不代表关闭或释放目录锁。
     *
     * @param directory 父测试传入的存储目录
     * @throws Exception 创建 Broker、保存消息或读取控制管道失败
     */
    private static void persistMessagesAndAwaitTermination(Path directory) throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);

        // 1. 子 JVM 创建自己的 Broker，顺序完成发送、确认、再次发送。
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        BrokerController brokerController = new BrokerController(brokerConfig);
        SendReceipt confirmed =
                brokerController
                        .getSendMessageProcessor()
                        .sendMessage(
                                new Message(
                                        TOPIC,
                                        CONFIRMED_MESSAGE_TEXT.getBytes(StandardCharsets.UTF_8)));
        MessageView messageView =
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(SEARCH_CONSUMER_GROUP, confirmed.getMessageQueue(), 1)
                        .get(0);
        brokerController
                .getAckMessageProcessor()
                .ackMessage(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
        brokerController
                .getSendMessageProcessor()
                .sendMessage(
                        new Message(TOPIC, PENDING_MESSAGE_TEXT.getBytes(StandardCharsets.UTF_8)));
        assertEquals(2, brokerController.getStoredMessageCount());
        assertEquals(1, brokerController.getUnacknowledgedMessageCount(SEARCH_CONSUMER_GROUP));

        // 2. 保存操作与前置检查完成后再输出完整标记行；此处没有 JUnit 运行器的进度输出。
        System.out.println(SAVED_SIGNAL);
        System.out.flush();

        // TODO:这里故意不使用 try-with-resources；需要验证的是未正常关闭 Broker 就被终止的情况。
        try {
            // 3. 父进程保持输入管道打开；子入口在这里等待，不主动结束或释放目录锁。
            System.in.read();
            throw new AssertionError("应由父进程强制终止，不能正常返回");
        } finally {
            // 保持原生文件资源的所有者可达；此操作不是释放文件锁，也不会写入新快照。
            Reference.reachabilityFence(brokerController);
        }
    }
}
