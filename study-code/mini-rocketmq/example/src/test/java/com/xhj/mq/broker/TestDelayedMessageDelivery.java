package com.xhj.mq.broker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.ClientManagerImpl;
import com.xhj.mq.client.java.impl.consumer.PushConsumerImpl;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.client.java.rpc.RpcClientImpl;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.model.store.DeadLetterRecord;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.GetConfigResponse;
import com.xhj.mq.protocol.Status;
import com.xhj.mq.protocol.converter.ProtocolValueConverter;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.StoreTestUtils;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * TestDelayedMessageDelivery
 *
 * @author XJks
 * @description 从发送十秒后首次投递开始，依次验证到期顺序、组间隔离、失败重试和真实网络消费。
 * <p>时间边界使用可控时钟；线程协作使用 CountDownLatch，不通过 sleep 猜测执行顺序。
 */
public class TestDelayedMessageDelivery {
    /**
     * 每个用例独立的真实磁盘目录，由 JUnit 清理。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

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
     * 第一个 Broker 的逻辑名称。
     */
    private static final String FIRST_BROKER_NAME = "broker-a";

    /**
     * 第二个 Broker 的逻辑名称。
     */
    private static final String SECOND_BROKER_NAME = "broker-b";

    /**
     * 模拟 Unix 毫秒时钟的起点；使用纪元后一天，便于测试回拨，不读取运行当天的日期。
     */
    private static final long INITIAL_TIME_MILLIS = Duration.ofDays(1).toMillis();

    /**
     * 网络和线程等待上限，与消息要求的十秒延迟不是同一个设置。
     */
    private static final Duration WAIT = Duration.ofSeconds(10);

    // ==================== 首次到期与后续失败处理 ====================

    /**
     * 发送成功表示已保存；十秒到期之前不能领取，到期后首次领取的次数仍为一。
     * <ol>
     * <li>{@link Message#scheduled(String, byte[], Instant)} 指定首次投递时间。</li>
     * <li>{@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)} → {@link com.xhj.mq.store.MessageStore#makeAvailableAt}
     * 保存正文，并登记等待时间。</li>
     * <li>{@link BrokerController#runDelayedMessageReleaseTask()} → {@link com.xhj.mq.store.MessageStore#releaseDueMessages}
     * 把到期记录的位置加入可消费列表。</li>
     * <li>{@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int)} 建立本次投递，之后再确认。</li>
     * </ol>
     */
    @Test
    public void testTenSecondDelayStartsBeforeFirstDelivery() throws Exception {
        // 1. 发送时指定十秒后的日期时间；不推进真实时钟，也不阻塞生产者十秒。
        AtomicLong millisAtomicLong = new AtomicLong(INITIAL_TIME_MILLIS);
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);
        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, () -> 0L, millisAtomicLong::get);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            Message message =
                    Message.scheduled(
                            TOPIC,
                            "文章 42 已发布".getBytes(StandardCharsets.UTF_8),
                            Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000)));
            SendReceipt receipt = new ProducerImpl(brokerClientManager).send(message);
            MessageQueue messageQueue = receipt.getMessageQueue();
            assertEquals(1, brokerController.getStoredMessageCount());
            assertEquals(message, brokerController.readStoredMessage(receipt));
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1)
                            .isEmpty());
            assertEquals(0, brokerController.getInFlightMessageCount(SEARCH_CONSUMER_GROUP));

            // 2. 还差一毫秒时，执行到期检查也不能提前投递。
            millisAtomicLong.addAndGet(9_999);
            brokerController.runDelayedMessageReleaseTask();
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1)
                            .isEmpty());

            // 3. 到达十秒边界后，原消息首次可领取；定时等待不计作处理失败。
            millisAtomicLong.incrementAndGet();
            brokerController.runDelayedMessageReleaseTask();
            MessageView messageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1)
                            .get(0);
            assertEquals(receipt.getMessageId(), messageView.getMessageId());
            assertEquals(1, messageView.getDeliveryAttempt());
            assertEquals(message, messageView.getMessage());
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
            assertTrue(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
        }
    }

    /**
     * 四条消息按保存位置说明“候选检查清单”与“实际响应”不同；已经过了指定时间的消息立即加入清单。
     * <p>输入顺序：位置 0 为二十秒消息，位置 1 为十秒消息，位置 2 为已经到期消息，位置 3 也在十秒到期。
     * 位置 2 先被领取并确认，但清单不删除它；十秒时 [2,1,3] 中的 2 被跳过，只返回位置 1、3。
     * 二十秒时再加入位置 0，Broker 跳过已确认项后只返回它。正文不按这个先后交换位置。
     * <p>{@link com.xhj.mq.store.MessageStore#readyOffsets(MessageQueue)} 返回候选位置，
     * {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int)} 按本组状态筛选后才形成实际响应。
     */
    @Test
    public void testDeliveryTimeRatherThanSendOrderControlsRelease() throws Exception {
        // 1. 故意先发送二十秒后投递的消息，再发送十秒后和已经到期的消息。
        AtomicLong millisAtomicLong = new AtomicLong(INITIAL_TIME_MILLIS);
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);
        DefaultMessageStore messageStore2 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore2)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, () -> 0L, millisAtomicLong::get)) {
            SendReceipt later =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "二十秒后".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 20_000))));
            SendReceipt earlier =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "十秒后".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000))));
            SendReceipt expired =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "已经到期".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli((INITIAL_TIME_MILLIS - 1))));
            SendReceipt sameTime =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "也在十秒后".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000))));
            MessageQueue messageQueue = later.getMessageQueue();
            assertEquals(0, later.getOffset());
            assertEquals(1, earlier.getOffset());
            assertEquals(2, expired.getOffset());
            assertEquals(3, sameTime.getOffset());
            assertEquals(List.of(2), brokerConfig.getMessageStore().readyOffsets(messageQueue));
            List<MessageView> immediateMessageViewList =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 4);
            assertEquals(1, immediateMessageViewList.size());
            assertEquals(expired.getMessageId(), immediateMessageViewList.get(0).getMessageId());
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(
                            SEARCH_CONSUMER_GROUP,
                            immediateMessageViewList.get(0).getReceiptHandle());
            assertEquals(List.of(2), brokerConfig.getMessageStore().readyOffsets(messageQueue));

            // 2. 十秒消息的保存位置 1、3 加到清单末尾。开头的 2 已确认，Broker 跳过它，只返回 1、3。
            millisAtomicLong.addAndGet(10_000);
            brokerController.runDelayedMessageReleaseTask();
            assertEquals(
                    List.of(2, 1, 3), brokerConfig.getMessageStore().readyOffsets(messageQueue));
            List<MessageView> readyMessageViewList =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 4);
            assertEquals(
                    List.of(earlier.getMessageId(), sameTime.getMessageId()),
                    readyMessageViewList.stream().map(MessageView::getMessageId).toList());
            assertEquals(
                    List.of(1L, 3L),
                    readyMessageViewList.stream()
                            .map(view -> view.getReceiptHandle().getOffset())
                            .toList());
            readyMessageViewList.forEach(
                    view ->
                            brokerController
                                    .getAckMessageProcessor()
                                    .ackMessage(SEARCH_CONSUMER_GROUP, view.getReceiptHandle()));

            // 3. 二十秒后才轮到最先保存的消息，它仍使用原来的消息编号和位置。
            millisAtomicLong.addAndGet(10_000);
            brokerController.runDelayedMessageReleaseTask();
            assertEquals(
                    List.of(2, 1, 3, 0), brokerConfig.getMessageStore().readyOffsets(messageQueue));
            MessageView lastMessageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1)
                            .get(0);
            assertEquals(later.getMessageId(), lastMessageView.getMessageId());
            assertEquals(0L, lastMessageView.getReceiptHandle().getOffset());
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, lastMessageView.getReceiptHandle());
        }
    }

    /**
     * 定时消息首次到期后消费失败、调整不可见时间并最终进入死信；重试不重新等待首次时间。
     * <p>search 组连续两次失败，audit 组先成功确认；日期回拨不影响单调时钟控制的重试，
     */
    @Test
    public void testDelayedMessageRetriesThenEntersDeadLetterState() throws Exception {
        // 1. 两组订阅同一消息；首次指定十秒后领取，search 最多尝试两次，audit 正常确认。
        AtomicLong millisAtomicLong = new AtomicLong(INITIAL_TIME_MILLIS);
        AtomicLong nanosAtomicLong = new AtomicLong();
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

        DefaultMessageStore messageStore3 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore3)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxAttempts(2)
                        .build();
        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, nanosAtomicLong::get, millisAtomicLong::get)) {
            SendReceipt originalSendReceipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "等待消费处理".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli(INITIAL_TIME_MILLIS + 10_000)));
            MessageQueue messageQueue = originalSendReceipt.getMessageQueue();
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1)
                            .isEmpty());
            millisAtomicLong.addAndGet(10_000);
            brokerController.runDelayedMessageReleaseTask();
            MessageView audit =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(AUDIT_CONSUMER_GROUP, messageQueue, 1)
                            .get(0);
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(AUDIT_CONSUMER_GROUP, audit.getReceiptHandle());
            MessageView messageView1 =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1)
                            .get(0);
            assertEquals(1, messageView1.getDeliveryAttempt());
            brokerController
                    .getChangeInvisibleTimeProcessor()
                    .changeInvisibleDuration(
                            SEARCH_CONSUMER_GROUP,
                            messageView1.getReceiptHandle(),
                            brokerController.getConfig().getRetryDelay().toNanos());

            // 2. 日期回拨后仍按重试时长重新领取，重试前一纳秒不能提前领取。
            millisAtomicLong.set(INITIAL_TIME_MILLIS);
            nanosAtomicLong.set(brokerConfig.getRetryDelay().toNanos() - 1);
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1)
                            .isEmpty());
            nanosAtomicLong.incrementAndGet();
            MessageView retry =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1)
                            .get(0);
            assertEquals(messageView1.getMessageId(), retry.getMessageId());
            assertEquals(2, retry.getDeliveryAttempt());
            assertNotEquals(messageView1.getReceiptHandle(), retry.getReceiptHandle());
            assertEquals(1, brokerController.getStoredMessageCount());

            // 3. 第二次失败耗尽上限；下一次检查保存死信，不让消费者再领取第三次。
            brokerController
                    .getChangeInvisibleTimeProcessor()
                    .changeInvisibleDuration(
                            SEARCH_CONSUMER_GROUP,
                            retry.getReceiptHandle(),
                            brokerController.getConfig().getRetryDelay().toNanos());
            nanosAtomicLong.addAndGet(brokerConfig.getRetryDelay().toNanos());
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1)
                            .isEmpty());
            assertEquals(1, brokerController.getBrokerState().getDeadLetters().size());
            DeadLetterRecord deadLetter = brokerController.getBrokerState().getDeadLetters().get(0);
            assertEquals(2, deadLetter.getDeliveryAttempts());
            assertTrue(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, originalSendReceipt));

            // 4. 原正文仍只有一份；另一个消费组的进度不受本组进入死信影响。
            assertTrue(brokerController.isAcknowledged(AUDIT_CONSUMER_GROUP, originalSendReceipt));
            assertEquals(1, brokerController.getStoredMessageCount());
        }
    }

    // ==================== 后台定时器与网络消费 ====================

    /**
     * 没有消费者在线时，Broker 定时线程也独立放行；关闭后不再访问已清空的记录。
     */
    @Test
    public void testBrokerTimerReleasesWithoutAConsumerAndStopsOnClose() throws Exception {
        // 1. 观察真实服务端定时线程；只有它执行完到期检查，才发出测试信号。
        AtomicLong millisAtomicLong = new AtomicLong(INITIAL_TIME_MILLIS);
        CountDownLatch releasedLatch = new CountDownLatch(1);
        AtomicReference<Thread> timerThreadAtomicReference = new AtomicReference<>();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);
        DefaultMessageStore messageStore4 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore4)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        BrokerController brokerController =
                new BrokerController(brokerConfig, () -> 0L, millisAtomicLong::get) {
                    @Override
                    synchronized void runDelayedMessageReleaseTask() {
                        long beforeCheck = millisAtomicLong.get();
                        super.runDelayedMessageReleaseTask();
                        if (beforeCheck >= INITIAL_TIME_MILLIS + 10_000) {
                            timerThreadAtomicReference.set(Thread.currentThread());
                            releasedLatch.countDown();
                        }
                    }
                };
        try (brokerController) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "消费者尚未启动".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000))));
            millisAtomicLong.addAndGet(10_000);
            assertTrue(releasedLatch.await(10, TimeUnit.SECONDS));
            assertNotEquals(Thread.currentThread(), timerThreadAtomicReference.get());
            assertEquals(
                    1,
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .size());

            // 2. 再存一条未到期记录，关闭时也要清理等待队列并停止定时线程。
            brokerController
                    .getSendMessageProcessor()
                    .sendMessage(
                            Message.scheduled(
                                    TOPIC,
                                    "关闭前仍在等待".getBytes(StandardCharsets.UTF_8),
                                    Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 20_000))));
        }
        timerThreadAtomicReference.get().join(WAIT.toMillis());
        assertFalse(timerThreadAtomicReference.get().isAlive());
        brokerController.runDelayedMessageReleaseTask();
        assertThrows(
                IllegalStateException.class,
                () ->
                        brokerController
                                .getSendMessageProcessor()
                                .sendMessage(
                                        Message.scheduled(
                                                TOPIC,
                                                "已关闭".getBytes(StandardCharsets.UTF_8),
                                                Instant.ofEpochMilli(INITIAL_TIME_MILLIS))));
    }

    /**
     * 两个独立连接通过真实 TCP 发送和消费；到期后一次业务失败进入普通服务端重投。
     * <p>{@link Producer#send(Message)} → {@link RpcClientImpl#sendMessage} →
     * {@link GrpcMessagingApplication} → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)}；
     * {@link PushConsumer#start()} 领取已放行消息，监听器返回成功后再发送确认 RPC。
     */
    @Test
    public void testGrpcDelayAndListenerRetryUseIndependentThreads() throws Exception {
        // 1. Broker 使用可控日期时钟；领取后仍使用真实单调时钟计算重试和不可见期限。
        AtomicLong millisAtomicLong = new AtomicLong(INITIAL_TIME_MILLIS);
        AtomicInteger attemptsAtomicInteger = new AtomicInteger();
        CountDownLatch succeededLatch = new CountDownLatch(1);
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);
        DefaultMessageStore messageStore5 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore5)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(
                             brokerConfig, System::nanoTime, millisAtomicLong::get);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager senderClientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
             ClientManager receiverClientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Message message =
                    Message.scheduled(
                            TOPIC,
                            "网络发送的文章通知".getBytes(StandardCharsets.UTF_8),
                            Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000)));
            SendReceipt receipt = new ProducerImpl(senderClientManager).send(message);
            assertEquals(
                    MessageType.DELAY,
                    receiverClientManager.getTopicRouteData(TOPIC).getMessageType());
            assertEquals(message, brokerController.readStoredMessage(receipt));
            assertTrue(
                    receiverClientManager
                            .receive(
                                    SEARCH_CONSUMER_GROUP,
                                    receipt.getMessageQueue(),
                                    1,
                                    Long.MAX_VALUE)
                            .isEmpty());

            // 2. 消费者启动后仍不能越过日期限制；推进时钟，由 Broker 自己的线程放行。
            try (PushConsumer consumer =
                         new PushConsumerImpl(
                                 receiverClientManager,
                                 TOPIC,
                                 SEARCH_CONSUMER_GROUP,
                                 view -> {
                                     int attempt = attemptsAtomicInteger.incrementAndGet();
                                     assertEquals(receipt.getMessageId(), view.getMessageId());
                                     if (attempt == 1) {
                                         return ConsumeResult.FAILURE;
                                     }
                                     assertEquals(2, view.getDeliveryAttempt());
                                     succeededLatch.countDown();
                                     return ConsumeResult.SUCCESS;
                                 },
                                 2,
                                 8)) {
                consumer.start();
                millisAtomicLong.addAndGet(10_000);
                assertTrue(succeededLatch.await(10, TimeUnit.SECONDS));
            }

            // 3. close 等待消费确认完成；重试没有追加正文，也没有再等待原来的十秒。
            assertEquals(2, attemptsAtomicInteger.get());
            assertTrue(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
            assertEquals(1, brokerController.getStoredMessageCount());
        }
    }

    // ==================== 消费组竞争与节点隔离 ====================

    /**
     * 到期只放行一次；同组并发竞争一次投递，不同组仍各领一份。
     */
    @Test
    public void testConcurrentConsumersCompeteWithinTheirOwnGroup() throws Exception {
        // 1. 两个组订阅同一条定时消息，到期前两组都不能领取。
        AtomicLong millisAtomicLong = new AtomicLong(INITIAL_TIME_MILLIS);
        ExecutorService consumerExecutor = Executors.newFixedThreadPool(2);
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(topicConfig);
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
        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(searchConsumerGroupConfig, auditConsumerGroupConfig);
        DefaultMessageStore messageStore6 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore6)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, () -> 0L, millisAtomicLong::get)) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            TOPIC,
                                            "两个组都需要处理".getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000))));
            MessageQueue messageQueue = receipt.getMessageQueue();
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(AUDIT_CONSUMER_GROUP, messageQueue, 1)
                            .isEmpty());
            millisAtomicLong.addAndGet(10_000);
            brokerController.runDelayedMessageReleaseTask();
            brokerController.runDelayedMessageReleaseTask();

            // 2. 同时放行两个 search 消费者；不猜谁先执行，只断言合计取得一次投递。
            CountDownLatch startLatch = new CountDownLatch(1);
            Future<List<MessageView>> receiveFuture1 =
                    consumerExecutor.submit(
                            () -> {
                                assertTrue(startLatch.await(10, TimeUnit.SECONDS));
                                return brokerController
                                        .getPopMessageProcessor()
                                        .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1);
                            });
            Future<List<MessageView>> receiveFuture2 =
                    consumerExecutor.submit(
                            () -> {
                                assertTrue(startLatch.await(10, TimeUnit.SECONDS));
                                return brokerController
                                        .getPopMessageProcessor()
                                        .receiveMessage(SEARCH_CONSUMER_GROUP, messageQueue, 1);
                            });
            startLatch.countDown();
            List<MessageView> firstBatchMessageViewList = receiveFuture1.get(10, TimeUnit.SECONDS);
            List<MessageView> secondBatchMessageViewList = receiveFuture2.get(10, TimeUnit.SECONDS);
            assertEquals(1, firstBatchMessageViewList.size() + secondBatchMessageViewList.size());
            MessageView searchView =
                    firstBatchMessageViewList.isEmpty()
                            ? secondBatchMessageViewList.get(0)
                            : firstBatchMessageViewList.get(0);
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, searchView.getReceiptHandle());

            // 3. search 的确认不替 audit 确认；消息编号相同，投递凭据不同。
            MessageView auditView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(AUDIT_CONSUMER_GROUP, messageQueue, 1)
                            .get(0);
            assertEquals(searchView.getMessageId(), auditView.getMessageId());
            assertNotEquals(searchView.getReceiptHandle(), auditView.getReceiptHandle());
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(AUDIT_CONSUMER_GROUP, auditView.getReceiptHandle());
            assertTrue(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
            assertTrue(brokerController.isAcknowledged(AUDIT_CONSUMER_GROUP, receipt));
        } finally {
            consumerExecutor.shutdownNow();
            assertTrue(consumerExecutor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    /**
     * 两个 Broker 各自判断首次投递时间；客户端仍按回执中的节点访问和确认。
     */
    @Test
    public void testTwoBrokersReleaseTheirOwnMessages() throws Exception {
        // 1. 两个节点配置相同主题，分别持有自己的消息与日期时钟。
        AtomicLong firstMillisAtomicLong = new AtomicLong(INITIAL_TIME_MILLIS);
        AtomicLong secondMillisAtomicLong = new AtomicLong(INITIAL_TIME_MILLIS);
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
        DefaultMessageStore messageStore7 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig firstBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore7)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .build();
        DefaultMessageStore messageStore8 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig secondBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore8)
                        .brokerName(SECOND_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .build();

        try (BrokerController brokerController1 =
                     new BrokerController(
                             firstBrokerConfig, System::nanoTime, firstMillisAtomicLong::get);
             BrokerController brokerController2 =
                     new BrokerController(
                             secondBrokerConfig, System::nanoTime, secondMillisAtomicLong::get);
             GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
             GrpcServer grpcServer2 = new GrpcServer(brokerController2, 0).start();
             RpcClientImpl firstConnection =
                     new RpcClientImpl("127.0.0.1", grpcServer1.getPort(), WAIT);
             RpcClientImpl secondConnection =
                     new RpcClientImpl("127.0.0.1", grpcServer2.getPort(), WAIT);
             ClientManager clientManager =
                     new ClientManagerImpl(List.of(firstConnection, secondConnection))) {
            Producer producer = new ProducerImpl(clientManager);
            SendReceipt firstReceipt =
                    producer.send(
                            Message.scheduled(
                                    TOPIC,
                                    "节点一的通知".getBytes(StandardCharsets.UTF_8),
                                    Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000))));
            SendReceipt secondReceipt =
                    producer.send(
                            Message.scheduled(
                                    TOPIC,
                                    "节点二的通知".getBytes(StandardCharsets.UTF_8),
                                    Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000))));
            assertEquals(FIRST_BROKER_NAME, firstReceipt.getMessageQueue().getBrokerName());
            assertEquals(SECOND_BROKER_NAME, secondReceipt.getMessageQueue().getBrokerName());

            // 2. 只推进节点一；节点二不能借用节点一的时钟提前放行。
            firstMillisAtomicLong.addAndGet(10_000);
            brokerController1.runDelayedMessageReleaseTask();
            MessageView firstView =
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, firstReceipt.getMessageQueue(), 1, 1024)
                            .get(0);
            assertEquals(firstReceipt.getMessageId(), firstView.getMessageId());
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, firstView.getReceiptHandle());
            assertTrue(
                    clientManager
                            .receive(
                                    SEARCH_CONSUMER_GROUP, secondReceipt.getMessageQueue(), 1, 1024)
                            .isEmpty());

            // 3. 节点二也到期后，才能从该节点领取，两个节点各只保存一条正文。
            secondMillisAtomicLong.addAndGet(10_000);
            brokerController2.runDelayedMessageReleaseTask();
            MessageView secondView =
                    clientManager
                            .receive(
                                    SEARCH_CONSUMER_GROUP, secondReceipt.getMessageQueue(), 1, 1024)
                            .get(0);
            assertEquals(secondReceipt.getMessageId(), secondView.getMessageId());
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, secondView.getReceiptHandle());
            assertTrue(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, firstReceipt));
            assertTrue(brokerController2.isAcknowledged(SEARCH_CONSUMER_GROUP, secondReceipt));
            assertEquals(1, brokerController1.getStoredMessageCount());
            assertEquals(1, brokerController2.getStoredMessageCount());
        }
    }

    // ==================== 容量与消息类型校验 ====================

    /**
     * 未到期消息也已经占用容量；不能靠定时参数绕过条数或正文大小限制。
     */
    @Test
    public void testPendingMessagesCountAgainstStorageLimits() throws Exception {
        // 1. 一条记录上限：第一条尚未到期，第二条也必须失败。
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
        DefaultMessageStore messageStore9 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore9)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .capacity(1)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, () -> 0L, () -> INITIAL_TIME_MILLIS)) {
            brokerController
                    .getSendMessageProcessor()
                    .sendMessage(
                            Message.scheduled(
                                    TOPIC,
                                    "等待中".getBytes(StandardCharsets.UTF_8),
                                    Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000))));
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            brokerController
                                    .getSendMessageProcessor()
                                    .sendMessage(
                                            Message.scheduled(
                                                    TOPIC,
                                                    "不能再存".getBytes(StandardCharsets.UTF_8),
                                                    Instant.ofEpochMilli(
                                                            (INITIAL_TIME_MILLIS + 20_000)))));
            assertEquals(1, brokerController.getStoredMessageCount());
        }

        // 2. 正文总量四字节：第一条占满，第二条虽未超条数，也不能再保存。

        DefaultMessageStore messageStore10 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig byteLimitedBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore10)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .maxMessageBytes(4)
                        .maxStoredBytes(4)
                        .build();

        try (BrokerController brokerController1 =
                     new BrokerController(
                             byteLimitedBrokerConfig, () -> 0L, () -> INITIAL_TIME_MILLIS)) {
            brokerController1
                    .getSendMessageProcessor()
                    .sendMessage(
                            Message.scheduled(
                                    TOPIC,
                                    "1234".getBytes(StandardCharsets.UTF_8),
                                    Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000))));
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            brokerController1
                                    .getSendMessageProcessor()
                                    .sendMessage(
                                            Message.scheduled(
                                                    TOPIC,
                                                    "5".getBytes(StandardCharsets.UTF_8),
                                                    Instant.ofEpochMilli(
                                                            (INITIAL_TIME_MILLIS + 20_000)))));
        }
    }

    /**
     * 主题模式、时间字段与分组字段相互对应，解码不能跳过这些检查。
     */
    @Test
    public void testMessageTypesAndProtocolPresenceAreValidated() throws Exception {
        // 1. 定时消息保留时间字段，普通消息没有该字段；所有主题类型都可通过协议往返。
        Message message =
                Message.scheduled(
                        TOPIC,
                        "延迟投递".getBytes(StandardCharsets.UTF_8),
                        Instant.ofEpochMilli((INITIAL_TIME_MILLIS + 10_000)));
        assertEquals(
                message,
                ProtocolValueConverter.toMessage(
                        ProtocolValueConverter.toProtocolMessage(message)));
        assertFalse(
                ProtocolValueConverter.toProtocolMessage(new Message(TOPIC, new byte[0]))
                        .hasDeliveryTimestamp());
        for (MessageType type : MessageType.values()) {
            TopicConfig topicConfig =
                    TopicConfig.builder().topicName(TOPIC).messageType(type).queueCount(1).build();
            List<TopicConfig> topicConfigList = List.of(topicConfig);
            SubscriptionGroupConfig searchConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(SEARCH_CONSUMER_GROUP)
                            .topic(TOPIC)
                            .build();
            List<SubscriptionGroupConfig> consumerGroupConfigList =
                    List.of(searchConsumerGroupConfig);

            DefaultMessageStore messageStore11 =
                    new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
            BrokerConfig brokerConfig1 =
                    BrokerConfig.builder()
                            .messageStore(messageStore11)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .build();
            try (BrokerController brokerController = new BrokerController(brokerConfig1);
                 GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                 ClientManager clientManager =
                         BrokerGrpcUtils.createClientManager(
                                 Duration.ofSeconds(5),
                                 new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
                assertEquals(type, clientManager.getTopicRouteData(TOPIC).getMessageType());
            }
        }
        GetConfigResponse getConfigResponse =
                GetConfigResponse.newBuilder()
                        .setStatus(Status.newBuilder().setCode(Code.OK).build())
                        .setMessageTypeValue(99)
                        .build();

        assertEquals(
                com.xhj.mq.protocol.MessageType.UNRECOGNIZED, getConfigResponse.getMessageType());

        // 2. 不允许分组和定时同时设置；明确填写零时间也不是“没有填写”。
        assertThrows(
                IllegalArgumentException.class,
                () -> new Message(TOPIC, new byte[0], "article-42", INITIAL_TIME_MILLIS));
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    com.xhj.mq.protocol.Message protocolMessage =
                            com.xhj.mq.protocol.Message.newBuilder()
                                    .setTopic(TOPIC)
                                    .setDeliveryTimestamp(
                                            com.google.protobuf.Timestamp.getDefaultInstance())
                                    .build();
                    ProtocolValueConverter.toMessage(protocolMessage);
                });

        // 3. 普通、FIFO 主题都拒绝定时消息；DELAY 主题拒绝缺少时间的普通消息。
        for (MessageType type : List.of(MessageType.NORMAL, MessageType.FIFO)) {
            TopicConfig currentTypeTopicConfig =
                    TopicConfig.builder().topicName(TOPIC).messageType(type).queueCount(1).build();
            List<TopicConfig> currentTypeTopicConfigList = List.of(currentTypeTopicConfig);
            SubscriptionGroupConfig currentTypeConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(SEARCH_CONSUMER_GROUP)
                            .topic(TOPIC)
                            .build();
            List<SubscriptionGroupConfig> currentTypeConsumerGroupConfigList =
                    List.of(currentTypeConsumerGroupConfig);
            DefaultMessageStore messageStore12 =
                    new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .messageStore(messageStore12)
                            .topics(currentTypeTopicConfigList)
                            .consumerGroups(currentTypeConsumerGroupConfigList)
                            .build();

            try (BrokerController brokerController1 = new BrokerController(brokerConfig)) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> brokerController1.getSendMessageProcessor().sendMessage(message));
            }
        }
        TopicConfig delayTopicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        List<TopicConfig> delayTopicConfigList = List.of(delayTopicConfig);
        SubscriptionGroupConfig delayConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        List<SubscriptionGroupConfig> delayConsumerGroupConfigList =
                List.of(delayConsumerGroupConfig);
        DefaultMessageStore messageStore13 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig delayBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore13)
                        .topics(delayTopicConfigList)
                        .consumerGroups(delayConsumerGroupConfigList)
                        .build();

        try (BrokerController brokerController2 = new BrokerController(delayBrokerConfig)) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            brokerController2
                                    .getSendMessageProcessor()
                                    .sendMessage(new Message(TOPIC, new byte[0])));
        }
    }
}
