package com.xhj.mq.client.java.impl.consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.broker.processor.AckMessageProcessor;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.exception.InternalErrorException;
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
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.StoreTestUtils;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * TestFifoMessageConsumption
 *
 * @author XJks
 * @description 沿同组消息的重试、死信与继续处理理解 FIFO，再比较整批串行、分组加速与跨批次约束。
 * <p>先运行 {@link #testFifoRetriesAndDeadLettersPreserveOrder()}，再对照批次和关闭案例。
 */
public class TestFifoMessageConsumption {
    /**
     * 每个用例独立的真实磁盘目录，由 JUnit 清理。
     */
    @Rule public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 事件消息使用的 Topic。
     */
    private static final String TOPIC = "events";

    /**
     * 本类主要消费者组的名称。
     */
    private static final String CONSUMER_GROUP = "search";

    /**
     * FIFO 路由测试使用的消息组。
     */
    private static final String MESSAGE_GROUP = "article-42";

    /**
     * 多条消息共用的 FIFO 分组标识。
     */
    private static final String SHARED_MESSAGE_GROUP = "same";

    /**
     * 第一个 FIFO 消息组。
     */
    private static final String FIRST_MESSAGE_GROUP = "alpha";

    /**
     * 第二个 FIFO 消息组。
     */
    private static final String SECOND_MESSAGE_GROUP = "beta";

    /**
     * 第三个 FIFO 消息组。
     */
    private static final String THIRD_MESSAGE_GROUP = "gamma";

    /**
     * 所有并发等待都有明确上限，不依赖 sleep 猜测执行进度。
     */
    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);

    // ==================== 同组消息的完整处理流程 ====================

    /**
     * 同组第一条重试后成功，第二条重试耗尽转死信，第三条才允许执行；从这一入口逐步跟随 FIFO 全链路。
     * <ol>
     *   <li>{@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)} 按消息组把三条消息路由到同一队列。</li>
     *   <li>{@link FifoConsumeService#consumeIteratively(ProcessQueue, java.util.Iterator)}
     *       取当前消息，调用 {@link ConsumeService#consume(MessageView)} 创建并提交任务，
     *       工作线程通过 {@link ConsumeTask#call()} 执行业务。</li>
     *   <li>{@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#eraseFifoMessage} 处理业务失败；
     *       未耗尽时只调用 {@link com.xhj.mq.client.java.message.MessageViewImpl#incrementAndGetDeliveryAttempt()}，再调用 {@link ConsumeService#consume(MessageView, java.time.Duration)}，由消费服务延迟提交另一次业务尝试；领取视图仍是同一个。</li>
     *   <li>最终失败后，{@link com.xhj.mq.client.java.impl.ClientManager#forwardMessageToDeadLetterQueue(String, com.xhj.mq.model.message.ReceiptHandle, int, Throwable)}
     *       按原队列找到地址，进入
     *       {@link com.xhj.mq.client.java.rpc.RpcClientImpl#forwardMessageToDeadLetterQueue}，
     *       此时才把最终本地次数写进请求。</li>
     *   <li>服务端 {@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication#forwardMessageToDeadLetterQueue}
     *       调用 {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue(String, com.xhj.mq.model.message.ReceiptHandle, int, String)} 保存死信；
     *       SDK 随后通过 {@link com.xhj.mq.client.java.impl.ClientManager#acknowledge(String, com.xhj.mq.model.message.ReceiptHandle)}
     *       对原记录发起 Ack；业务直接成功时则由 {@link ProcessQueueImpl#ackMessage(MessageView)} 发起同一确认接口。</li>
     *   <li>{@link ProcessQueueImpl#eraseFifoMessage} 的结果处理和 {@link ProcessQueue#evictCache(MessageView)} 释放通知都结束后，FIFO 完成链才推进下一条。
     *       Broker 的领取次数与 SDK 本地次数并非实时同步，存储视图中可以分别为 1 和 3。</li>
     * </ol>
     * <p>应用只编写监听器，不手工增加次数、保存死信或发送 Ack；上游对应链接位于以上核心类的方法 JavaDoc。
     */
    @Test
    public void testFifoRetriesAndDeadLettersPreserveOrder() throws Exception {
        // 1. 三条消息属于同一组：第一条第三次成功，第二条始终失败，第三条直接成功。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);
        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
                GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager brokerClientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(5),
                                new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt sendReceipt1 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {1}, SHARED_MESSAGE_GROUP));
            SendReceipt failed =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {2}, SHARED_MESSAGE_GROUP));
            SendReceipt sendReceipt3 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {3}, SHARED_MESSAGE_GROUP));
            List<String> consumeCallList = new CopyOnWriteArrayList<>();
            List<ReceiptHandle> firstReceiptHandleList = new CopyOnWriteArrayList<>();
            AtomicInteger failedAttemptsAtomicInteger = new AtomicInteger();
            ConsumerConfig consumerConfig =
                    ConsumerConfig.builder()
                            .consumeWorkerThreadCount(4)
                            .fifoConsumeAccelerator(true)
                            .build();

            try (PushConsumer consumer =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                int value = view.getMessage().getBody()[0];
                                consumeCallList.add(value + ":" + view.getDeliveryAttempt());
                                if (value == 1) {
                                    // 2. 第一条在本次投递内重试；成功确认前，第二条不能进入监听器。
                                    firstReceiptHandleList.add(view.getReceiptHandle());
                                    return view.getDeliveryAttempt() < 3
                                            ? ConsumeResult.FAILURE
                                            : ConsumeResult.SUCCESS;
                                }
                                assertTrue(
                                        brokerController.isAcknowledged(
                                                CONSUMER_GROUP, sendReceipt1));
                                if (value == 2) {
                                    // 3. 第二条持续失败，最多三次包含首次，不能再出现第四次尝试。
                                    assertEquals(
                                            failedAttemptsAtomicInteger.incrementAndGet(),
                                            view.getDeliveryAttempt());
                                    return ConsumeResult.FAILURE;
                                }
                                // 4. 第三条开始前，第二条必须已保存死信并完成原消息确认。
                                assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, failed));
                                assertEquals(
                                        1,
                                        brokerController.getBrokerState().getDeadLetters().size());
                                return ConsumeResult.SUCCESS;
                            },
                            consumerConfig)) {
                // 5. 等最后一条确认，再等消费线程退出，使调用记录与缓存观察不受清理时序影响。
                consumer.start();
                assertTrue(
                        brokerController.awaitAcknowledged(
                                CONSUMER_GROUP, sendReceipt3, WAIT_TIMEOUT));
                consumer.close();

                // 6. 四个工作线程也不能越过前一条；第一条三次尝试共用同一次领取凭据。
                assertEquals(
                        List.of("1:1", "1:2", "1:3", "2:1", "2:2", "2:3", "3:1"), consumeCallList);
                assertEquals(1, new HashSet<>(firstReceiptHandleList).size());
                assertEquals(3, failedAttemptsAtomicInteger.get());
                assertEquals(1, brokerController.getBrokerState().getDeadLetters().size());
                assertEquals(
                        3,
                        brokerController
                                .getBrokerState()
                                .getDeadLetters()
                                .get(0)
                                .getDeliveryAttempts());
                assertEquals(
                        failed.getMessageQueue().getTopic(),
                        brokerController.getBrokerState().getDeadLetters().get(0).getTopic());
                assertEquals(
                        failed.getMessageQueue().getQueueId(),
                        brokerController.getBrokerState().getDeadLetters().get(0).getQueueId());
                assertEquals(
                        failed.getOffset(),
                        brokerController.getBrokerState().getDeadLetters().get(0).getOffset());
                assertEquals(0, consumer.getCachedMessageCount());
            }
        }
    }

    /**
     * Broker 明确拒绝第一条消息的 Ack 时，同组第二条不能越过它。
     */
    @Test
    public void testRejectedAcknowledgementStopsFifoBatch() throws Exception {
        // 1. 同组两条消息一次领取；冻结 Broker 时钟，避免凭据过期引入下一轮领取。
        TopicConfig topicConfig =
                TopicConfig.builder().topicName(TOPIC).messageType(MessageType.FIFO).build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore2 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore2)
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .build();
        AtomicInteger acknowledgementRequestsAtomicInteger = new AtomicInteger();
        String rejection = "拒绝确认第一条消息";
        BrokerController brokerController =
                new BrokerController(brokerConfig, () -> 0L) {

                    @Override
                    public AckMessageProcessor getAckMessageProcessor() {
                        return new AckMessageProcessor(this) {
                            @Override
                            public synchronized void ackMessage(
                                    String group, ReceiptHandle receiptHandle) {
                                acknowledgementRequestsAtomicInteger.incrementAndGet();
                                if (receiptHandle.getOffset() == 0) {
                                    throw new IllegalStateException(rejection);
                                }
                                super.ackMessage(group, receiptHandle);
                            }
                        };
                    }
                };

        try (brokerController;
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager clientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(2),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            SendReceipt sendReceipt1 =
                    clientManagerProducer.send(
                            new Message(TOPIC, new byte[] {1}, SHARED_MESSAGE_GROUP));
            SendReceipt sendReceipt2 =
                    clientManagerProducer.send(
                            new Message(TOPIC, new byte[] {2}, SHARED_MESSAGE_GROUP));
            List<Integer> consumeCallList = new CopyOnWriteArrayList<>();
            ConsumerConfig consumerConfig =
                    ConsumerConfig.builder()
                            .receiveBatchSize(2)
                            .cachedMessageCountPerQueue(2)
                            .autoRenew(false)
                            .build();
            try (PushConsumer consumer =
                    new PushConsumerImpl(
                            clientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                consumeCallList.add((int) view.getMessage().getBody()[0]);
                                return ConsumeResult.SUCCESS;
                            },
                            consumerConfig)) {
                // 2. 业务第一次执行成功，Broker 明确拒绝确认；SDK 不循环重试，也不继续执行同组下一条。
                consumer.start();
                Throwable throwable = consumer.awaitFailure(WAIT_TIMEOUT);
                assertTrue(throwable instanceof InternalErrorException);
                assertEquals(rejection, throwable.getMessage());
                consumer.close();
                assertEquals(1, acknowledgementRequestsAtomicInteger.get());
                assertEquals(List.of(1), consumeCallList);
                assertEquals(0, consumer.getCachedMessageCount());
                assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, sendReceipt1));
                assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, sendReceipt2));
                assertEquals(2, brokerController.getInFlightMessageCount(CONSUMER_GROUP));
            }
        }
    }

    // ==================== 批次串行与分组加速 ====================

    /**
     * 关闭加速时，不同组在同一批次也按接收顺序处理。
     */
    @Test
    public void testDisabledAcceleratorSerializesWholeBatch() throws Exception {
        // 1. 只有一个队列，三个不同组一定落入同一批，线程池故意配 4 个线程。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);
        DefaultMessageStore messageStore3 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore3)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
                GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager brokerClientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(5),
                                new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt sendReceipt1 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {1}, FIRST_MESSAGE_GROUP));
            SendReceipt sendReceipt2 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {2}, SECOND_MESSAGE_GROUP));
            SendReceipt sendReceipt3 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {3}, THIRD_MESSAGE_GROUP));
            List<Integer> consumeCallList = new CopyOnWriteArrayList<>();
            ConsumerConfig consumerConfig =
                    ConsumerConfig.builder().consumeWorkerThreadCount(4).build();

            try (PushConsumer consumer =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                int value = view.getMessage().getBody()[0];
                                if (value == 2) {
                                    assertTrue(
                                            brokerController.isAcknowledged(
                                                    CONSUMER_GROUP, sendReceipt1));
                                }
                                if (value == 3) {
                                    assertTrue(
                                            brokerController.isAcknowledged(
                                                    CONSUMER_GROUP, sendReceipt2));
                                }
                                consumeCallList.add(value);
                                return ConsumeResult.SUCCESS;
                            },
                            consumerConfig)) {
                // 2. 等最后一条确认，完整顺序只能是 1、2、3。
                consumer.start();
                assertTrue(
                        brokerController.awaitAcknowledged(
                                CONSUMER_GROUP, sendReceipt3, WAIT_TIMEOUT));
                consumer.close();
                assertEquals(List.of(1, 2, 3), consumeCallList);
            }
        }
    }

    /**
     * 分组加速只作用于当前批次；第一组阻塞时第二组可以完成，下一批仍不能越过旧批。
     *
     * TODO:此处 CONSUMER_GROUP 始终是同一个消费者组；FIRST_MESSAGE_GROUP/SECOND_MESSAGE_GROUP/THIRD_MESSAGE_GROUP 是 Message 的三个消息组，不是三个消费者组。
     *   第一批最多三条：第一组正文首字节 1、2 收入一个 List，第二组的 3 收入另一个 List；开启加速后 1 阻塞时 3 可完成，但 2 必须等 1。第三组的 4 属于下一批，不能因前批中某个消息组已完成就提前领取。
     *   本用例直接调用 SendMessageProcessor.sendMessage 构造 Broker 中的消息；含生产者 SDK/gRPC 的完整跨端链见 {@link com.xhj.mq.client.java.rpc.TestGrpcMessaging#testFifoRetriesThenForwardsToDeadLetterQueue()}。
     */
    @Test
    public void testAcceleratorDoesNotBypassQueueBatch() throws Exception {
        // 1. 前三条组成第一批，最后一条属于下一批；同组 alpha 的两条必须有序。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);
        DefaultMessageStore messageStore4 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore4)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
                GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager brokerClientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(5),
                                new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt sendReceipt1 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {1}, FIRST_MESSAGE_GROUP));
            SendReceipt sendReceipt2 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {2}, FIRST_MESSAGE_GROUP));
            SendReceipt parallel =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {3}, SECOND_MESSAGE_GROUP));
            SendReceipt nextBatch =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {4}, THIRD_MESSAGE_GROUP));
            CountDownLatch enteredLatch = new CountDownLatch(1);
            CountDownLatch releaseLatch = new CountDownLatch(1);
            Set<Integer> startedMessageSet = ConcurrentHashMap.newKeySet();
            ConsumerConfig consumerConfig =
                    ConsumerConfig.builder()
                            .receiveBatchSize(3)
                            .consumeWorkerThreadCount(4)
                            .fifoConsumeAccelerator(true)
                            .build();

            PushConsumer consumer =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                int value = view.getMessage().getBody()[0];
                                startedMessageSet.add(value);
                                if (value == 1) {
                                    enteredLatch.countDown();
                                    assertTrue(
                                            "等待放行信号超时",
                                            releaseLatch.await(
                                                    Duration.ofSeconds(5).toNanos(),
                                                    TimeUnit.NANOSECONDS));
                                }
                                if (value == 2) {
                                    assertTrue(
                                            brokerController.isAcknowledged(
                                                    CONSUMER_GROUP, sendReceipt1));
                                }
                                if (value == 4) {
                                    assertTrue(
                                            brokerController.isAcknowledged(
                                                    CONSUMER_GROUP, sendReceipt2));
                                }
                                return ConsumeResult.SUCCESS;
                            },
                            consumerConfig);
            try {
                consumer.start();
                assertTrue(
                        "等待消费者进入处理方法超时",
                        enteredLatch.await(Duration.ofSeconds(5).toNanos(), TimeUnit.NANOSECONDS));
                assertTrue(
                        brokerController.awaitAcknowledged(CONSUMER_GROUP, parallel, WAIT_TIMEOUT));

                // 2. beta 已完成但 alpha 未完成：既不能跑 alpha 的下一条，也不能领取下一批。
                assertEquals(Set.of(1, 3), startedMessageSet);
                assertTrue(
                        brokerController
                                .getPopMessageProcessor()
                                .receiveMessage(CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 4)
                                .isEmpty());
                assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, nextBatch));

                // 3. 释放第一组，两个批次才全部完成。
                releaseLatch.countDown();
                assertTrue(
                        brokerController.awaitAcknowledged(
                                CONSUMER_GROUP, nextBatch, WAIT_TIMEOUT));
                consumer.close();
                assertEquals(Set.of(1, 2, 3, 4), startedMessageSet);
            } finally {
                releaseLatch.countDown();
                consumer.close();
            }
        }
    }

    // ==================== 关闭与路由校验 ====================

    /**
     * close 必须保留调度器，等 FIFO 重试链完成后再关闭线程池。
     */
    @Test
    public void testCloseWaitsForLocalRetryAndAcknowledgement() throws Exception {
        // 1. 第一条在业务中阻塞，让 close 确实遇到未完成的链。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(topicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);
        DefaultMessageStore messageStore5 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore5)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
                GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager brokerClientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(5),
                                new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[] {1}, SHARED_MESSAGE_GROUP));
            CountDownLatch enteredLatch = new CountDownLatch(1);
            CountDownLatch releaseLatch = new CountDownLatch(1);
            AtomicInteger attemptsAtomicInteger = new AtomicInteger();
            PushConsumer consumer =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                attemptsAtomicInteger.incrementAndGet();
                                enteredLatch.countDown();
                                assertTrue(
                                        "等待放行信号超时",
                                        releaseLatch.await(
                                                Duration.ofSeconds(5).toNanos(),
                                                TimeUnit.NANOSECONDS));
                                return view.getDeliveryAttempt() == 1
                                        ? ConsumeResult.FAILURE
                                        : ConsumeResult.SUCCESS;
                            },
                            2,
                            2);
            ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
            try {
                consumer.start();
                assertTrue(
                        "等待消费者进入处理方法超时",
                        enteredLatch.await(Duration.ofSeconds(5).toNanos(), TimeUnit.NANOSECONDS));
                Future<?> consumerCloseFuture =
                        closeExecutor.submit(
                                () -> {
                                    consumer.close();
                                    return null;
                                });
                assertFalse(consumerCloseFuture.isDone());

                // 2. 放行后还需本地重试一次；关闭完成必须意味着这次确认也完成。
                releaseLatch.countDown();
                consumerCloseFuture.get(5, TimeUnit.SECONDS);
                assertEquals(2, attemptsAtomicInteger.get());
                assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));
                assertTrue(consumer.isTerminated());
            } finally {
                releaseLatch.countDown();
                closeExecutor.shutdownNow();
                consumer.close();
            }
        }
    }

    /**
     * 相同消息组稳定路由，不同消息组可以落到同一队列；MQ 只使用调用方提供的分组字符串。
     */
    @Test
    public void testGroupRoutingAndMessageTypeValidation() throws Exception {
        // 1. 用实际 Guava 公式核对上游 Proxy 的队列选择，而非自创取模规则。
        TopicConfig fourQueueTopicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(4)
                        .build();
        List<TopicConfig> topicConfigList = List.of(fourQueueTopicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);
        DefaultMessageStore messageStore6 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore6)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        BrokerController brokerController = new BrokerController(brokerConfig);
        Message message = new Message(TOPIC, new byte[] {1}, MESSAGE_GROUP);
        SendReceipt sendReceipt1 = brokerController.getSendMessageProcessor().sendMessage(message);
        SendReceipt sendReceipt2 = brokerController.getSendMessageProcessor().sendMessage(message);
        assertEquals(
                com.google.common.hash.Hashing.consistentHash(MESSAGE_GROUP.hashCode(), 4),
                sendReceipt1.getMessageQueue().getQueueId());
        assertEquals(sendReceipt1.getMessageQueue(), sendReceipt2.getMessageQueue());
        assertEquals(sendReceipt1.getOffset() + 1, sendReceipt2.getOffset());

        // 2. 主题类型不能混用；无组消息不能假装 FIFO。
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        brokerController
                                .getSendMessageProcessor()
                                .sendMessage(new Message(TOPIC, new byte[] {1})));
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).queueCount(1).build();

        DefaultMessageStore messageStore7 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig normalBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore7)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .capacity(10)
                        .maxMessageBytes(10)
                        .build();

        BrokerController normalBrokerController = new BrokerController(normalBrokerConfig);
        assertThrows(
                IllegalArgumentException.class,
                () -> normalBrokerController.getSendMessageProcessor().sendMessage(message));
        assertThrows(IllegalArgumentException.class, () -> new Message(TOPIC, new byte[] {1}, " "));
    }
}
