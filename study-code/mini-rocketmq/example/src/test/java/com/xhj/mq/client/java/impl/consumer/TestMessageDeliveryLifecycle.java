package com.xhj.mq.client.java.impl.consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.broker.processor.AckMessageProcessor;
import com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor;
import com.xhj.mq.broker.processor.SendMessageProcessor;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.exception.BadRequestException;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.ConsumerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.model.store.DeadLetterRecord;
import com.xhj.mq.proxy.common.ProxyException;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.StoreTestUtils;

import io.grpc.Status;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * TestMessageDeliveryLifecycle
 *
 * @author XJks
 * @description 验证普通重投、凭据续期与到期接管，再观察消费失败、死信保存与确认的部分成功。
 * <p>{@link #testNormalRetriesUseNewDeliveriesThenDeadLetter()} 手动推进状态，
 * {@link #testNormalConsumerRetriesWithoutStoppingReception()} 验证 SDK 后台调度，二者分别检查规则与执行。
 * <p>涉及到期的案例推进 AtomicLong 时钟；并发案例使用信号等待，不靠 sleep 复现。
 */
public class TestMessageDeliveryLifecycle {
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
    private static final String CONSUMER_GROUP = "search";

    /**
     * 多条消息共用的 FIFO 分组标识。
     */
    private static final String SHARED_MESSAGE_GROUP = "same";

    /**
     * 所有异步结果的等待上限。
     */
    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);

    // ==================== 普通消息重新领取：状态规则与后台消费 ====================

    /**
     * 普通失败在 Broker 等待到期，再以新凭据投递；三次包含首次。
     */
    @Test
    public void testNormalRetriesUseNewDeliveriesThenDeadLetter() throws Exception {
        // 1. 时钟固定为 0；一条消息首次领取即 attempt=1。
        AtomicLong clockAtomicLong = new AtomicLong();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(3)
                        .invisibleDuration(Duration.ofMillis(100))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, clockAtomicLong::get)) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{1}));
            List<ReceiptHandle> receiptHandleList = new ArrayList<>();

            // 2. 每次失败后推进 10ms 重试间隔；不是在同一投递里调用三次监听器。
            for (int attempt = 1; attempt <= 3; attempt++) {
                MessageView messageView =
                        brokerController
                                .getPopMessageProcessor()
                                .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                                .get(0);
                assertEquals(attempt, messageView.getDeliveryAttempt());
                receiptHandleList.add(messageView.getReceiptHandle());
                brokerController
                        .getChangeInvisibleTimeProcessor()
                        .changeInvisibleDuration(
                                CONSUMER_GROUP,
                                messageView.getReceiptHandle(),
                                brokerController.getConfig().getRetryDelay().toNanos());
                assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));
                assertTrue(
                        brokerController
                                .getPopMessageProcessor()
                                .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                                .isEmpty());
                clockAtomicLong.addAndGet(Duration.ofMillis(10).toNanos());
            }

            // 3. 第四次服务端检查转死信，不会交出第 4 次业务尝试。
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .isEmpty());
            assertEquals(3, new HashSet<>(receiptHandleList).size());
            assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));
            assertEquals(1, brokerController.getBrokerState().getDeadLetters().size());
            DeadLetterRecord deadLetter = brokerController.getBrokerState().getDeadLetters().get(0);
            assertEquals(3, deadLetter.getDeliveryAttempts());
            assertEquals(BrokerController.UNREPORTED_FAILURE_DESCRIPTION, deadLetter.getFailure());

            // 4. 消费者只领取、不确认也不上报原因：不可见期限逐次到达，Broker 最终保存未知原因的死信。
            SendReceipt unreportedReceipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{2}));
            for (int attempt = 1; attempt <= 3; attempt++) {
                MessageView messageView1 =
                        brokerController
                                .getPopMessageProcessor()
                                .receiveMessage(
                                        CONSUMER_GROUP, unreportedReceipt.getMessageQueue(), 1)
                                .get(0);
                assertEquals(attempt, messageView1.getDeliveryAttempt());
                clockAtomicLong.addAndGet(brokerConfig.getInvisibleDuration().toNanos());
            }
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(CONSUMER_GROUP, unreportedReceipt.getMessageQueue(), 1)
                            .isEmpty());
            DeadLetterRecord unreported = brokerController.getBrokerState().getDeadLetters().get(1);
            String unknownCause = "Broker 未收到成功确认，且未取得业务失败原因";
            assertEquals(unreportedReceipt.getMessageQueue().getTopic(), unreported.getTopic());
            assertEquals(unreportedReceipt.getMessageQueue().getQueueId(), unreported.getQueueId());
            assertEquals(unreportedReceipt.getOffset(), unreported.getOffset());
            assertEquals(unknownCause, unreported.getFailure());
            assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, unreportedReceipt));

            // 5. 消费者只请求失败延期，Broker 不知道远端异常；最终仍记录原因未知的事实。
            SendReceipt emptyCauseReceipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{3}));
            for (int attempt = 1; attempt <= 3; attempt++) {
                MessageView messageView2 =
                        brokerController
                                .getPopMessageProcessor()
                                .receiveMessage(
                                        CONSUMER_GROUP, emptyCauseReceipt.getMessageQueue(), 1)
                                .get(0);
                brokerController
                        .getChangeInvisibleTimeProcessor()
                        .changeInvisibleDuration(
                                CONSUMER_GROUP,
                                messageView2.getReceiptHandle(),
                                brokerController.getConfig().getRetryDelay().toNanos());
                clockAtomicLong.addAndGet(brokerConfig.getRetryDelay().toNanos());
            }
            assertTrue(
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(CONSUMER_GROUP, emptyCauseReceipt.getMessageQueue(), 1)
                            .isEmpty());
            DeadLetterRecord emptyCause = brokerController.getBrokerState().getDeadLetters().get(2);
            assertEquals(emptyCauseReceipt.getMessageQueue().getTopic(), emptyCause.getTopic());
            assertEquals(emptyCauseReceipt.getMessageQueue().getQueueId(), emptyCause.getQueueId());
            assertEquals(emptyCauseReceipt.getOffset(), emptyCause.getOffset());
            assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, emptyCauseReceipt));
            assertEquals(3, brokerController.getBrokerState().getDeadLetters().size());
            assertEquals(unknownCause, emptyCause.getFailure());
        }
    }

    /**
     * 普通模式的完整后台失败路径，与手动推进服务端状态的案例对应。
     */
    @Test
    public void testNormalConsumerRetriesWithoutStoppingReception() throws Exception {
        // 1. 前两次失败，第三次成功；另一条消息仍可独立完成。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore2 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore2)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(3)
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt failing =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{1}));
            SendReceipt other =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{2}));
            List<ReceiptHandle> receiptHandleList = new CopyOnWriteArrayList<>();
            try (PushConsumer consumer =
                         new PushConsumerImpl(
                                 brokerClientManager,
                                 TOPIC,
                                 CONSUMER_GROUP,
                                 view -> {
                                     if (view.getMessage().getBody()[0] == 1) {
                                         receiptHandleList.add(view.getReceiptHandle());
                                         return view.getDeliveryAttempt() < 3
                                                 ? ConsumeResult.FAILURE
                                                 : ConsumeResult.SUCCESS;
                                     }
                                     return ConsumeResult.SUCCESS;
                                 },
                                 2,
                                 2)) {
                consumer.start();
                assertTrue(
                        brokerController.awaitAcknowledged(CONSUMER_GROUP, failing, WAIT_TIMEOUT));
                assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, other, WAIT_TIMEOUT));
                consumer.close();

                // 2. 三次领取有三个凭据，业务失败没有让整个消费者停止。
                assertEquals(3, receiptHandleList.size());
                assertEquals(3, new HashSet<>(receiptHandleList).size());
                assertTrue(brokerController.getBrokerState().getDeadLetters().isEmpty());
            }
        }
    }

    // ==================== 领取凭据的续期与到期接管 ====================

    /**
     * 凭据续期后要转换，旧凭据不能直接确认；最多续到首次登记后的 250ms。
     */
    @Test
    public void testRenewalChangesHandleAndHonorsTotalLimit() throws Exception {
        // 1. 原投递 100ms 过期，管理器最多续到 250ms。
        AtomicLong clockAtomicLong = new AtomicLong();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore4 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore4)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(3)
                        .invisibleDuration(Duration.ofMillis(100))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, clockAtomicLong::get);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             clockAtomicLong::get,
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{1}));
            MessageView messageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .get(0);
            ReceiptHandleManager receiptHandleManager =
                    new ReceiptHandleManager(
                            brokerClientManager, CONSUMER_GROUP, Duration.ofMillis(250));
            receiptHandleManager.register(messageView.getReceiptHandle());

            // 2. 60ms 时剩 40ms，续至 160ms；客户端原凭据不变，管理器保存新凭据。
            clockAtomicLong.set(Duration.ofMillis(60).toNanos());
            receiptHandleManager.renewExpiringReceiptHandles();
            ReceiptHandle renewedReceiptHandle =
                    receiptHandleManager.validateAndGetReceiptHandle(
                            messageView.getReceiptHandle());
            assertNotEquals(messageView.getReceiptHandle(), renewedReceiptHandle);
            assertThrows(
                    ProxyException.class,
                    () ->
                            brokerController
                                    .getAckMessageProcessor()
                                    .ackMessage(CONSUMER_GROUP, messageView.getReceiptHandle()));
            assertEquals(
                    Duration.ofMillis(100).toNanos(),
                    brokerController
                            .getMessageDeliveryState(CONSUMER_GROUP, renewedReceiptHandle)
                            .getAvailableAt()
                            - clockAtomicLong.get());

            // 3. 120ms 续至 220ms，180ms 最多续至 250ms，不能每次都重置累计上限。
            clockAtomicLong.set(Duration.ofMillis(120).toNanos());
            receiptHandleManager.renewExpiringReceiptHandles();
            clockAtomicLong.set(Duration.ofMillis(180).toNanos());
            receiptHandleManager.renewExpiringReceiptHandles();
            assertEquals(
                    Duration.ofMillis(70).toNanos(),
                    brokerController
                            .getMessageDeliveryState(
                                    CONSUMER_GROUP,
                                    receiptHandleManager.validateAndGetReceiptHandle(
                                            messageView.getReceiptHandle()))
                            .getAvailableAt()
                            - clockAtomicLong.get());
            clockAtomicLong.set(Duration.ofMillis(250).toNanos());
            receiptHandleManager.renewExpiringReceiptHandles();
            assertThrows(
                    BadRequestException.class,
                    () ->
                            receiptHandleManager.validateAndGetReceiptHandle(
                                    messageView.getReceiptHandle()));
            MessageView redelivery =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .get(0);
            assertEquals(2, redelivery.getDeliveryAttempt());
            assertNotEquals(messageView.getReceiptHandle(), redelivery.getReceiptHandle());
        }
    }

    /**
     * 后台定时器真实执行续期；最终确认仍使用监听器收到的原凭据转换。
     */
    @Test
    public void testConsumerAutomaticallyRenewsRunningMessage() throws Exception {
        // 1. 时钟只由测试推进；续期成功信号来自真实的后台维护调用。
        AtomicLong clockAtomicLong = new AtomicLong();
        CountDownLatch renewedLatch = new CountDownLatch(1);
        AtomicInteger consumeCallsAtomicInteger = new AtomicInteger();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore5 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore5)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(3)
                        .invisibleDuration(Duration.ofMillis(100))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, clockAtomicLong::get) {

                         @Override
                         public ChangeInvisibleTimeProcessor getChangeInvisibleTimeProcessor() {
                             return new ChangeInvisibleTimeProcessor(this) {
                                 @Override
                                 public synchronized ReceiptHandle changeInvisibleDuration(
                                         String group,
                                         ReceiptHandle receiptHandle,
                                         long remaining) {
                                     ReceiptHandle currentReceiptHandle =
                                             super.changeInvisibleDuration(
                                                     group, receiptHandle, remaining);
                                     renewedLatch.countDown();
                                     return currentReceiptHandle;
                                 }
                             };
                         }
                     };
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            Producer brokerClientManagerProducer = new ProducerImpl(brokerClientManager);
            SendReceipt receipt =
                    brokerClientManagerProducer.send(new Message(TOPIC, new byte[]{1}));
            CountDownLatch enteredLatch = new CountDownLatch(1);
            CountDownLatch releaseLatch = new CountDownLatch(1);
            PushConsumer consumer =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                consumeCallsAtomicInteger.incrementAndGet();
                                enteredLatch.countDown();
                                assertTrue(
                                        "等待放行信号超时",
                                        releaseLatch.await(
                                                Duration.ofSeconds(5).toNanos(),
                                                TimeUnit.NANOSECONDS));
                                return ConsumeResult.SUCCESS;
                            },
                            1,
                            1);
            try {
                consumer.start();
                assertTrue(
                        "等待消费者进入处理方法超时",
                        enteredLatch.await(Duration.ofSeconds(5).toNanos(), TimeUnit.NANOSECONDS));
                clockAtomicLong.set(Duration.ofMillis(60).toNanos());
                assertTrue(
                        "等待信号 renewed 超时",
                        renewedLatch.await(Duration.ofSeconds(5).toNanos(), TimeUnit.NANOSECONDS));

                // 2. 120ms 已过原始 100ms 期限，但续期后仍可确认，不应执行第二次业务。
                clockAtomicLong.set(Duration.ofMillis(120).toNanos());
                releaseLatch.countDown();
                assertTrue(
                        brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
                consumer.close();
                assertEquals(1, consumeCallsAtomicInteger.get());
                assertTrue(brokerController.getBrokerState().getDeadLetters().isEmpty());
            } finally {
                releaseLatch.countDown();
                consumer.close();
            }
        }
    }

    /**
     * 过期不会杀死旧业务线程；新投递完成后旧线程的确认不能覆盖新投递。
     */
    @Test
    public void testExpiredWorkerCanOverlapRedeliveryButCannotAcknowledgeIt() throws Exception {
        // 1. 关闭自动续期，第一轮业务保持阻塞；缓存和线程数都允许第二轮进入。
        AtomicLong clockAtomicLong = new AtomicLong();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore6 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore6)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(3)
                        .invisibleDuration(Duration.ofMillis(100))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, clockAtomicLong::get);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{1}));
            CountDownLatch oldEnteredLatch = new CountDownLatch(1);
            CountDownLatch releaseOldLatch = new CountDownLatch(1);
            List<Integer> attemptList = new CopyOnWriteArrayList<>();
            ConsumerConfig consumerConfig =
                    ConsumerConfig.builder()
                            .autoRenew(false)
                            .consumeWorkerThreadCount(2)
                            .cachedMessageCountPerQueue(2)
                            .build();

            PushConsumer consumer =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                attemptList.add(view.getDeliveryAttempt());
                                if (view.getDeliveryAttempt() == 1) {
                                    oldEnteredLatch.countDown();
                                    assertTrue(
                                            "等待信号 releaseOld 超时",
                                            releaseOldLatch.await(
                                                    Duration.ofSeconds(5).toNanos(),
                                                    TimeUnit.NANOSECONDS));
                                }
                                return ConsumeResult.SUCCESS;
                            },
                            consumerConfig);
            try {
                consumer.start();
                assertTrue(
                        "等待信号 oldEntered 超时",
                        oldEnteredLatch.await(
                                Duration.ofSeconds(5).toNanos(), TimeUnit.NANOSECONDS));
                clockAtomicLong.set(Duration.ofMillis(100).toNanos());

                // SDK 的维护周期会唤醒接收线程；Broker 时钟推进不会直接向客户端发送通知。
                assertTrue(
                        brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
                assertEquals(List.of(1, 2), attemptList);

                // 2. 旧任务后来成功，但 MQ 只能拒绝旧凭据，不能撤回它已做过的业务操作。
                releaseOldLatch.countDown();
                Throwable throwable = consumer.awaitFailure(WAIT_TIMEOUT);
                assertTrue(throwable instanceof BadRequestException);
                consumer.close();
                assertEquals(0, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
                assertEquals(1, brokerController.getStoredMessageCount());
            } finally {
                releaseOldLatch.countDown();
                consumer.close();
            }
        }
    }

    /**
     * FIFO 旧批次部分确认后，其余投递未过期就不能领取新批；全部到期可重投旧偏移。
     */
    @Test
    public void testFifoBatchExpiresOnlyAfterAllActiveDeliveriesEnd() throws Exception {
        // 1. 领取前两条，第三条留给下一批；第一条确认，第二条续期到 160ms。
        AtomicLong clockAtomicLong = new AtomicLong();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore7 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore7)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(3)
                        .invisibleDuration(Duration.ofMillis(100))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        BrokerController brokerController =
                new BrokerController(brokerConfig, clockAtomicLong::get);
        SendReceipt sendReceipt1 =
                brokerController
                        .getSendMessageProcessor()
                        .sendMessage(new Message(TOPIC, new byte[]{1}, SHARED_MESSAGE_GROUP));
        brokerController
                .getSendMessageProcessor()
                .sendMessage(new Message(TOPIC, new byte[]{2}, SHARED_MESSAGE_GROUP));
        brokerController
                .getSendMessageProcessor()
                .sendMessage(new Message(TOPIC, new byte[]{3}, SHARED_MESSAGE_GROUP));
        List<MessageView> batchMessageViewList =
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 2);
        brokerController
                .getAckMessageProcessor()
                .ackMessage(CONSUMER_GROUP, batchMessageViewList.get(0).getReceiptHandle());
        clockAtomicLong.set(Duration.ofMillis(60).toNanos());
        brokerController
                .getChangeInvisibleTimeProcessor()
                .changeInvisibleDuration(
                        CONSUMER_GROUP,
                        batchMessageViewList.get(1).getReceiptHandle(),
                        Duration.ofMillis(100).toNanos());

        // 2. 原始 100ms 已过，但第二条续期仍有效，第三条不能越过批次。
        clockAtomicLong.set(Duration.ofMillis(100).toNanos());
        assertTrue(
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 2)
                        .isEmpty());
        clockAtomicLong.set(Duration.ofMillis(160).toNanos());
        List<MessageView> nextMessageViewList =
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 2);
        assertEquals(
                List.of(1L, 2L),
                nextMessageViewList.stream().map(v -> v.getReceiptHandle().getOffset()).toList());
        assertEquals(2, nextMessageViewList.get(0).getDeliveryAttempt());
        assertEquals(1, nextMessageViewList.get(1).getDeliveryAttempt());
    }

    /**
     * 强制关闭不确认未完成消息；另一个客户端可提前启动，在消息不可见期限到期后接管重试。
     */
    @Test
    public void testCloseTimeoutLeavesMessageForNextConsumer() throws Exception {
        // 1. 让旧监听器暂时忽略中断，证明 close 超时不等于工作线程退出。
        AtomicLong clockAtomicLong = new AtomicLong();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore8 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore8)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(3)
                        .invisibleDuration(Duration.ofMillis(100))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, clockAtomicLong::get);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{1}));
            CountDownLatch enteredLatch = new CountDownLatch(1);
            CountDownLatch interruptedLatch = new CountDownLatch(1);
            CountDownLatch releaseLatch = new CountDownLatch(1);
            PushConsumer pushConsumer1 =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                enteredLatch.countDown();
                                try {
                                    assertTrue(
                                            "等待放行信号超时",
                                            releaseLatch.await(
                                                    Duration.ofSeconds(5).toNanos(),
                                                    TimeUnit.NANOSECONDS));
                                } catch (InterruptedException shutdownInterruptedException) {
                                    interruptedLatch.countDown();
                                    assertTrue(
                                            "等待放行信号超时",
                                            releaseLatch.await(
                                                    Duration.ofSeconds(5).toNanos(),
                                                    TimeUnit.NANOSECONDS));
                                }
                                return ConsumeResult.FAILURE;
                            },
                            1,
                            1);
            AtomicInteger attemptAtomicInteger = new AtomicInteger();
            PushConsumer pushConsumer2 =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                attemptAtomicInteger.set(view.getDeliveryAttempt());
                                return ConsumeResult.SUCCESS;
                            },
                            1,
                            1);
            try {
                pushConsumer1.start();
                assertTrue(
                        "等待消费者进入处理方法超时",
                        enteredLatch.await(Duration.ofSeconds(5).toNanos(), TimeUnit.NANOSECONDS));
                assertThrows(
                        IllegalStateException.class,
                        () -> pushConsumer1.close(Duration.ofMillis(20)));
                assertTrue(
                        "等待信号 interrupted 超时",
                        interruptedLatch.await(
                                Duration.ofSeconds(5).toNanos(), TimeUnit.NANOSECONDS));
                assertFalse(pushConsumer1.isTerminated());
                assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));
                pushConsumer2.start();
                assertEquals(2, brokerController.getRegisteredConsumerCount(CONSUMER_GROUP));
                assertThrows(IllegalStateException.class, brokerController::close);

                // 2. 旧线程返回失败并真实退出，原消息交回 Broker；推进重试时间让已启动的另一客户端接收。
                releaseLatch.countDown();
                pushConsumer1.close();
                clockAtomicLong.addAndGet(Duration.ofMillis(10).toNanos());

                // SDK 的维护周期会唤醒接收线程；Broker 时钟推进不会直接向客户端发送通知。
                assertTrue(
                        brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
                pushConsumer2.close();
                assertEquals(2, attemptAtomicInteger.get());
                assertEquals(1, brokerController.getStoredMessageCount());
            } finally {
                releaseLatch.countDown();
                pushConsumer1.close();
                pushConsumer2.close();
            }
        }
    }

    // ==================== 死信保存与原消息确认 ====================

    /**
     * FIFO 死信请求自动重试，不增加监听器次数。
     */
    @Test
    public void testConsumerRetriesDeadLetterRequestWithoutRepeatingListener() throws Exception {
        // 1. 模拟转死信和 Ack 的 RPC 各暂时失败一次，用计数区分三种操作。
        AtomicInteger savesAtomicInteger = new AtomicInteger();
        AtomicInteger acknowledgementsAtomicInteger = new AtomicInteger();
        AtomicInteger listenersAtomicInteger = new AtomicInteger();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore10 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore10)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(1)
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig) {

                         @Override
                         public SendMessageProcessor getSendMessageProcessor() {
                             return new SendMessageProcessor(this) {
                                 @Override
                                 public synchronized void forwardMessageToDeadLetterQueue(
                                         String group,
                                         ReceiptHandle receiptHandle,
                                         int deliveryAttempt,
                                         String cause) {
                                     if (savesAtomicInteger.incrementAndGet() == 1) {
                                         throw Status.UNAVAILABLE
                                                 .withDescription("模拟转死信 RPC 暂时不可用")
                                                 .asRuntimeException();
                                     }
                                     super.forwardMessageToDeadLetterQueue(
                                             group, receiptHandle, deliveryAttempt, cause);
                                 }
                             };
                         }

                         @Override
                         public AckMessageProcessor getAckMessageProcessor() {
                             return new AckMessageProcessor(this) {
                                 @Override
                                 public synchronized void ackMessage(
                                         String group, ReceiptHandle receiptHandle) {
                                     if (acknowledgementsAtomicInteger.incrementAndGet() == 1) {
                                         throw Status.UNAVAILABLE
                                                 .withDescription("模拟 Ack RPC 暂时不可用")
                                                 .asRuntimeException();
                                     }
                                     super.ackMessage(group, receiptHandle);
                                 }
                             };
                         }
                     };
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{1}, SHARED_MESSAGE_GROUP));
            try (PushConsumer consumer =
                         new PushConsumerImpl(
                                 brokerClientManager,
                                 TOPIC,
                                 CONSUMER_GROUP,
                                 view -> {
                                     listenersAtomicInteger.incrementAndGet();
                                     return ConsumeResult.FAILURE;
                                 },
                                 1,
                                 1)) {
                consumer.start();
                assertTrue(
                        brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
                consumer.close();

                // 2. 三次保存请求 = 保存失败 + 保存成功确认失败 + 复用记录确认成功。
                assertEquals(1, listenersAtomicInteger.get());
                assertEquals(3, savesAtomicInteger.get());
                assertEquals(2, acknowledgementsAtomicInteger.get());
                assertEquals(1, brokerController.getBrokerState().getDeadLetters().size());
            }
        }
    }

    /**
     * 成功业务遇到确认请求失败，只重试确认，不能把业务再执行一遍。
     */
    @Test
    public void testAcknowledgementRetryDoesNotRepeatSuccessfulListener() throws Exception {
        // 1. Ack 第一次遇到临时 RPC 故障、第二次成功；监听器始终成功。
        AtomicInteger requestsAtomicInteger = new AtomicInteger();
        AtomicInteger callsAtomicInteger = new AtomicInteger();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore11 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore11)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(3)
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig) {

                         @Override
                         public AckMessageProcessor getAckMessageProcessor() {
                             return new AckMessageProcessor(this) {
                                 @Override
                                 public synchronized void ackMessage(
                                         String group, ReceiptHandle receiptHandle) {
                                     if (requestsAtomicInteger.incrementAndGet() == 1) {
                                         throw Status.UNAVAILABLE
                                                 .withDescription("模拟 Ack RPC 暂时不可用")
                                                 .asRuntimeException();
                                     }
                                     super.ackMessage(group, receiptHandle);
                                 }
                             };
                         }
                     };
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{1}));
            try (PushConsumer consumer =
                         new PushConsumerImpl(
                                 brokerClientManager,
                                 TOPIC,
                                 CONSUMER_GROUP,
                                 view -> {
                                     callsAtomicInteger.incrementAndGet();
                                     return ConsumeResult.SUCCESS;
                                 },
                                 1,
                                 1)) {
                consumer.start();
                assertTrue(
                        brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
                consumer.close();

                // 2. 请求次数与业务尝试次数分开计数。
                assertEquals(1, callsAtomicInteger.get());
                assertEquals(2, requestsAtomicInteger.get());
            }
        }
    }

    /**
     * 普通模式转死信由服务端推进；确认失败后下次检查仍复用已有记录。
     */
    @Test
    public void testNormalDeadLetterAcknowledgementFailureIsRetriedByBroker() throws Exception {
        // 1. 普通消息只允许一次业务尝试，确认请求第一次失败。
        AtomicLong clockAtomicLong = new AtomicLong();
        AtomicInteger acknowledgementsAtomicInteger = new AtomicInteger();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore12 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore12)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(1)
                        .invisibleDuration(Duration.ofMillis(100))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        BrokerController brokerController =
                new BrokerController(brokerConfig, clockAtomicLong::get) {

                    @Override
                    public AckMessageProcessor getAckMessageProcessor() {
                        return new AckMessageProcessor(this) {
                            @Override
                            public synchronized void ackMessage(
                                    String group, ReceiptHandle receiptHandle) {
                                if (acknowledgementsAtomicInteger.incrementAndGet() == 1) {
                                    throw new IllegalStateException("确认请求失败");
                                }
                                super.ackMessage(group, receiptHandle);
                            }
                        };
                    }
                };
        SendReceipt receipt =
                brokerController
                        .getSendMessageProcessor()
                        .sendMessage(new Message(TOPIC, new byte[]{1}));
        MessageView messageView =
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                        .get(0);
        brokerController
                .getChangeInvisibleTimeProcessor()
                .changeInvisibleDuration(
                        CONSUMER_GROUP,
                        messageView.getReceiptHandle(),
                        brokerController.getConfig().getRetryDelay().toNanos());
        clockAtomicLong.addAndGet(Duration.ofMillis(10).toNanos());

        // 2. 服务端保存死信但确认失败，结果不能冒充已经完成。
        assertTrue(
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                        .isEmpty());
        assertEquals(1, brokerController.getBrokerState().getDeadLetters().size());
        assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));

        // 3. 下次检查只重试管理操作，死信数量仍是 1，业务没有第 2 次投递。
        clockAtomicLong.addAndGet(Duration.ofMillis(10).toNanos());
        assertTrue(
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                        .isEmpty());
        assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));
        assertEquals(1, brokerController.getBrokerState().getDeadLetters().size());
        assertEquals(2, acknowledgementsAtomicInteger.get());
    }

    /**
     * 同一轮接收中，前面的消息重新投递，后面的消息转死信失败，仍不能放行再后面的记录。
     */
    @Test
    public void testFifoDeadLetterFailureKeepsQueueBlocked() throws Exception {
        // 1. 同批两条消息分别用过一次、两次机会，随后都超时；第三条还没有领取。
        AtomicLong clockAtomicLong = new AtomicLong();
        AtomicInteger savesAtomicInteger = new AtomicInteger();
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore13 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore13)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(2)
                        .invisibleDuration(Duration.ofMillis(100))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        BrokerController brokerController =
                new BrokerController(brokerConfig, clockAtomicLong::get) {

                    @Override
                    public SendMessageProcessor getSendMessageProcessor() {
                        return new SendMessageProcessor(this) {
                            @Override
                            public synchronized void forwardMessageToDeadLetterQueue(
                                    String group,
                                    ReceiptHandle receiptHandle,
                                    int deliveryAttempt,
                                    String failure) {
                                if (savesAtomicInteger.incrementAndGet() == 1) {
                                    throw new IllegalStateException("模拟死信保存暂时失败");
                                }
                                super.forwardMessageToDeadLetterQueue(
                                        group, receiptHandle, deliveryAttempt, failure);
                            }
                        };
                    }
                };
        SendReceipt sendReceipt1 =
                brokerController
                        .getSendMessageProcessor()
                        .sendMessage(new Message(TOPIC, new byte[]{1}, SHARED_MESSAGE_GROUP));
        SendReceipt failed =
                brokerController
                        .getSendMessageProcessor()
                        .sendMessage(new Message(TOPIC, new byte[]{2}, SHARED_MESSAGE_GROUP));
        SendReceipt lastSendReceipt =
                brokerController
                        .getSendMessageProcessor()
                        .sendMessage(new Message(TOPIC, new byte[]{3}, SHARED_MESSAGE_GROUP));
        List<MessageView> initialMessageViewList =
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 2);
        assertEquals(2, initialMessageViewList.size());
        clockAtomicLong.set(TimeUnit.MILLISECONDS.toNanos(100));

        // 2. 同批两条都第二次领取；第一条确认，第二条仍未确认，到期后尝试转死信但保存失败。
        List<MessageView> repeatedMessageViewList =
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 2);
        assertEquals(2, repeatedMessageViewList.size());
        assertEquals(sendReceipt1.getMessageId(), repeatedMessageViewList.get(0).getMessageId());
        assertEquals(failed.getMessageId(), repeatedMessageViewList.get(1).getMessageId());
        brokerController
                .getAckMessageProcessor()
                .ackMessage(CONSUMER_GROUP, repeatedMessageViewList.get(0).getReceiptHandle());
        clockAtomicLong.set(TimeUnit.MILLISECONDS.toNanos(200));
        assertTrue(
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 3)
                        .isEmpty());
        assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, failed));
        assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, lastSendReceipt));

        // 3. 到达 10ms 重试时间，第二条保存并确认后，第三条才能首次领取。
        clockAtomicLong.set(TimeUnit.MILLISECONDS.toNanos(210));
        List<MessageView> nextMessageViewList =
                brokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 3);
        assertEquals(1, nextMessageViewList.size());
        assertEquals(lastSendReceipt.getMessageId(), nextMessageViewList.get(0).getMessageId());
        assertEquals(1, nextMessageViewList.get(0).getDeliveryAttempt());
        assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, failed));
        assertEquals(2, savesAtomicInteger.get());
        assertEquals(1, brokerController.getBrokerState().getDeadLetters().size());
    }
}
