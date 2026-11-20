package com.xhj.mq.client.java.impl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.broker.processor.ClientManageProcessor;
import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.exception.BadRequestException;
import com.xhj.mq.client.java.exception.ProxyTimeoutException;
import com.xhj.mq.client.java.impl.consumer.PushConsumerImpl;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.client.java.rpc.RpcClientImpl;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.ConsumerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.StoreTestUtils;

import io.grpc.Status;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * TestMultiBrokerMessaging
 *
 * @author XJks
 * @description 从独立客户端的完整链路开始，再验证同组竞争、跨组隔离、FIFO、死信和节点失联。
 * <p>完整链路：{@link Producer#send(Message)} → {@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send(Message)}
 * → {@link RpcClientImpl#sendMessage} → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)}；
 * 两个 {@link PushConsumer#start()} 各自创建接收线程和监听器线程池，通过
 * {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int, long)} 竞争领取；
 * {@link ClientManager#acknowledge(String, ReceiptHandle)} 按凭据中的节点身份发送确认。
 * <p>客户端只拿端口，不拿服务端对象；测试直接查询 Broker 仅用于最后断言存储和进度。
 */
public class TestMultiBrokerMessaging {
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
     * 两个不同地址故意使用的重复 Broker 名称。
     */
    private static final String DUPLICATE_BROKER_NAME = "same-id";

    /**
     * 网络和线程等待上限；测试时钟仅用于精确推进不可见期限。
     */
    private static final Duration WAIT = Duration.ofSeconds(10);

    /**
     * 完整并发案例中每个生产者发送四条；两个生产者共八条，两个 Broker 各保存四条。
     */
    private static final int MESSAGES_PER_PRODUCER = 4;

    // ==================== 多生产者、多消费者与多 Broker ====================

    /**
     * 两个生产者、两个后台消费者和两个 Broker 都有各自的 gRPC 连接与线程。
     */
    @Test
    public void testTwoProducersAndTwoConsumersShareTwoBrokers() throws Exception {
        // 每个消费者只缓存并处理一条消息，让并发参与条件在用例中可见。
        ConsumerConfig consumerConfig =
                ConsumerConfig.builder()
                        .consumeWorkerThreadCount(1)
                        .cachedMessageCountPerQueue(1)
                        .receiveBatchSize(1)
                        .build();

        // 1. 两个节点都存在 events/queueId=0；brokerName 让它们成为不同队列。
        ExecutorService publisherExecutor = Executors.newFixedThreadPool(2);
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
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig firstBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();
        DefaultMessageStore messageStore2 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig secondBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore2)
                        .brokerName(SECOND_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        try (BrokerController brokerController1 = new BrokerController(firstBrokerConfig);
             BrokerController brokerController2 = new BrokerController(secondBrokerConfig);
             GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
             GrpcServer grpcServer2 = new GrpcServer(brokerController2, 0).start();
             ClientManager firstPublisherClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()));
             ClientManager secondPublisherClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()));
             ClientManager firstReceiverClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()));
             ClientManager secondReceiverClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()))) {
            CountDownLatch startSendingLatch = new CountDownLatch(1);
            Future<List<SendReceipt>> sendFuture1 =
                    publisherExecutor.submit(
                            () -> {
                                assertTrue(
                                        "等待生产者开始发送超时",
                                        startSendingLatch.await(
                                                WAIT.toNanos(), TimeUnit.NANOSECONDS));
                                Producer producer = new ProducerImpl(firstPublisherClientManager);
                                List<SendReceipt> sentReceiptList = new ArrayList<>();
                                for (int number = 1; number <= MESSAGES_PER_PRODUCER; number++) {
                                    String messageText = "producer-a-article-" + number;
                                    Message message =
                                            new Message(
                                                    TOPIC,
                                                    messageText.getBytes(StandardCharsets.UTF_8));
                                    sentReceiptList.add(producer.send(message));
                                }
                                return sentReceiptList;
                            });
            Future<List<SendReceipt>> sendFuture2 =
                    publisherExecutor.submit(
                            () -> {
                                assertTrue(
                                        "等待生产者开始发送超时",
                                        startSendingLatch.await(
                                                WAIT.toNanos(), TimeUnit.NANOSECONDS));
                                Producer producer = new ProducerImpl(secondPublisherClientManager);
                                List<SendReceipt> sentReceiptList = new ArrayList<>();
                                for (int number = 1; number <= MESSAGES_PER_PRODUCER; number++) {
                                    String messageText = "producer-b-article-" + number;
                                    Message message =
                                            new Message(
                                                    TOPIC,
                                                    messageText.getBytes(StandardCharsets.UTF_8));
                                    sentReceiptList.add(producer.send(message));
                                }
                                return sentReceiptList;
                            });
            startSendingLatch.countDown();
            List<SendReceipt> sendReceiptList =
                    new ArrayList<>(sendFuture1.get(10, TimeUnit.SECONDS));
            sendReceiptList.addAll(sendFuture2.get(10, TimeUnit.SECONDS));
            assertEquals(4, brokerController1.getStoredMessageCount());
            assertEquals(4, brokerController2.getStoredMessageCount());
            assertNotEquals(
                    brokerController1.getMessageQueues().get(0),
                    brokerController2.getMessageQueues().get(0));

            // 2. 每实例每队列只缓存一条。阻塞首个回调，确保两个独立消费者都实际参与处理。
            CountDownLatch bothConsumersEnteredLatch = new CountDownLatch(2);
            CountDownLatch releaseListenersLatch = new CountDownLatch(1);
            CountDownLatch consumedLatch = new CountDownLatch(8);
            Map<String, AtomicInteger> body2Count = new ConcurrentHashMap<>();
            Set<String> consumerThreadNameSet = ConcurrentHashMap.newKeySet();
            try (PushConsumer firstConsumer =
                         new PushConsumerImpl(
                                 firstReceiverClientManager,
                                 TOPIC,
                                 SEARCH_CONSUMER_GROUP,
                                 createBlockingMessageListener(
                                         bothConsumersEnteredLatch,
                                         releaseListenersLatch,
                                         consumedLatch,
                                         body2Count,
                                         consumerThreadNameSet),
                                 consumerConfig);
                 PushConsumer secondConsumer =
                         new PushConsumerImpl(
                                 secondReceiverClientManager,
                                 TOPIC,
                                 SEARCH_CONSUMER_GROUP,
                                 createBlockingMessageListener(
                                         bothConsumersEnteredLatch,
                                         releaseListenersLatch,
                                         consumedLatch,
                                         body2Count,
                                         consumerThreadNameSet),
                                 consumerConfig)) {
                try {
                    firstConsumer.start();
                    secondConsumer.start();
                    assertTrue(
                            "等待两个消费者进入处理方法超时",
                            bothConsumersEnteredLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
                    assertEquals(
                            2, brokerController1.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));
                    assertEquals(
                            2, brokerController2.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));
                } finally {
                    releaseListenersLatch.countDown();
                }
                assertTrue("等待消息处理完成超时", consumedLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
            }

            // 3. 每条记录只在一个节点保存，本轮无超时，每个正文恰好处理一次；audit 组尚未消费。
            assertEquals(8, body2Count.size());
            body2Count.values().forEach(count -> assertEquals(1, count.get()));
            assertEquals(2, consumerThreadNameSet.size());
            for (SendReceipt receipt : sendReceiptList) {
                BrokerController ownerBrokerController =
                        receipt.getMessageQueue().getBrokerName().equals(FIRST_BROKER_NAME)
                                ? brokerController1
                                : brokerController2;
                assertTrue(ownerBrokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
                assertFalse(ownerBrokerController.isAcknowledged(AUDIT_CONSUMER_GROUP, receipt));
            }
            assertEquals(0, brokerController1.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));
            assertEquals(0, brokerController2.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));
        } finally {
            publisherExecutor.shutdownNow();
            assertTrue(publisherExecutor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    /**
     * 一个正文，两份组进度；组名或 Broker 错误时不能确认，续期也必须回到原节点。
     */
    @Test
    public void testConsumerGroupsAndBrokerReceiptsAreIsolated() throws Exception {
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
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore3 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig firstBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore3)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();
        DefaultMessageStore messageStore4 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig secondBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore4)
                        .brokerName(SECOND_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        try (BrokerController brokerController1 = new BrokerController(firstBrokerConfig);
             BrokerController brokerController2 = new BrokerController(secondBrokerConfig);
             GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
             GrpcServer grpcServer2 = new GrpcServer(brokerController2, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()));
             ClientManager wrongBroker =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()))) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            // 1. 一条消息分别交给两个组；消息编号相同，投递凭据不同。
            SendReceipt receipt =
                    clientManagerProducer.send(
                            new Message(TOPIC, "article-1".getBytes(StandardCharsets.UTF_8)));
            MessageView search =
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024)
                            .get(0);
            MessageView audit =
                    clientManager
                            .receive(AUDIT_CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024)
                            .get(0);
            assertEquals(search.getMessageId(), audit.getMessageId());
            assertNotEquals(search.getReceiptHandle(), audit.getReceiptHandle());
            assertEquals(1, brokerController1.getStoredMessageCount());
            assertThrows(
                    BadRequestException.class,
                    () ->
                            clientManager.acknowledge(
                                    AUDIT_CONSUMER_GROUP, search.getReceiptHandle()));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            wrongBroker.acknowledge(
                                    SEARCH_CONSUMER_GROUP, search.getReceiptHandle()));

            // 2. 调整 search 的不可见时间并更换凭据，不改变 audit 的状态。
            ReceiptHandle renewedReceiptHandle =
                    clientManager.changeInvisibleDuration(
                            SEARCH_CONSUMER_GROUP, search.getReceiptHandle(), WAIT.toNanos());
            assertThrows(
                    BadRequestException.class,
                    () ->
                            clientManager.acknowledge(
                                    SEARCH_CONSUMER_GROUP, search.getReceiptHandle()));
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, renewedReceiptHandle);
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, renewedReceiptHandle);
            assertTrue(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
            assertFalse(brokerController1.isAcknowledged(AUDIT_CONSUMER_GROUP, receipt));
            clientManager.acknowledge(AUDIT_CONSUMER_GROUP, audit.getReceiptHandle());
            assertTrue(brokerController1.isAcknowledged(AUDIT_CONSUMER_GROUP, receipt));
        }
    }

    /**
     * FIFO 的批次限制在 Broker 按组保存，换消费者也不能跳过未完成的前一条。
     */
    @Test
    public void testFifoRoutingAndOrderAcrossConsumerInstances() throws Exception {
        AtomicLong clockAtomicLong = new AtomicLong();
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
        DefaultMessageStore messageStore5 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig firstBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore5)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();
        DefaultMessageStore messageStore6 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig secondBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore6)
                        .brokerName(SECOND_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        try (BrokerController brokerController1 =
                     new BrokerController(firstBrokerConfig, clockAtomicLong::get);
             BrokerController brokerController2 =
                     new BrokerController(secondBrokerConfig, clockAtomicLong::get);
             GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
             GrpcServer grpcServer2 = new GrpcServer(brokerController2, 0).start();
             ClientManager clientManager1 =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()));
             ClientManager clientManager2 =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()))) {
            Producer clientManager1Producer = new ProducerImpl(clientManager1);
            Producer clientManager2Producer = new ProducerImpl(clientManager2);
            // 1. 地址列表顺序相反，但同一 messageGroup 路由结果相同。顺序以已完成的 Send 为依据。
            SendReceipt created =
                    clientManager1Producer.send(
                            new Message(
                                    TOPIC,
                                    "created".getBytes(StandardCharsets.UTF_8),
                                    "article-1"));
            SendReceipt edited =
                    clientManager2Producer.send(
                            new Message(
                                    TOPIC, "edited".getBytes(StandardCharsets.UTF_8), "article-1"));
            assertEquals(created.getMessageQueue(), edited.getMessageQueue());
            assertEquals(created.getOffset() + 1, edited.getOffset());
            MessageQueue messageQueue = created.getMessageQueue();

            // 2. 第一实例持有 created，第二实例不能抢到 edited；另一个组仍能独立领取 created。
            MessageView originalMessageView =
                    clientManager1.receive(SEARCH_CONSUMER_GROUP, messageQueue, 1, 1024).get(0);
            assertTrue(
                    clientManager2.receive(SEARCH_CONSUMER_GROUP, messageQueue, 1, 1024).isEmpty());
            MessageView audit =
                    clientManager2.receive(AUDIT_CONSUMER_GROUP, messageQueue, 1, 1024).get(0);
            assertEquals(created.getMessageId(), audit.getMessageId());
            clientManager2.acknowledge(AUDIT_CONSUMER_GROUP, audit.getReceiptHandle());

            // 3. 原实例失去租期后，另一实例先重新处理 created，确认后才能接收 edited。
            clockAtomicLong.addAndGet(Duration.ofSeconds(31).toNanos());
            MessageView replacement =
                    clientManager2.receive(SEARCH_CONSUMER_GROUP, messageQueue, 1, 1024).get(0);
            assertEquals(created.getMessageId(), replacement.getMessageId());
            assertThrows(
                    BadRequestException.class,
                    () ->
                            clientManager1.acknowledge(
                                    SEARCH_CONSUMER_GROUP, originalMessageView.getReceiptHandle()));
            clientManager2.forwardMessageToDeadLetterQueue(
                    SEARCH_CONSUMER_GROUP,
                    replacement.getReceiptHandle(),
                    3,
                    new IllegalStateException("业务重试"));
            assertTrue(
                    clientManager1.receive(SEARCH_CONSUMER_GROUP, messageQueue, 1, 1024).isEmpty());
            clientManager2.acknowledge(SEARCH_CONSUMER_GROUP, replacement.getReceiptHandle());
            MessageView nextMessageView =
                    clientManager1.receive(SEARCH_CONSUMER_GROUP, messageQueue, 1, 1024).get(0);
            assertEquals(edited.getMessageId(), nextMessageView.getMessageId());
            clientManager1.acknowledge(SEARCH_CONSUMER_GROUP, nextMessageView.getReceiptHandle());
        }
    }

    // ==================== 并发争领与失联接管 ====================

    /**
     * 同组原子领取，租期内不重复；超时后另一客户端接管，旧凭据不能确认新投递。
     */
    @Test
    public void testConcurrentReceiversAndExpiredDeliveryTakeover() throws Exception {
        AtomicLong clockAtomicLong = new AtomicLong();
        ExecutorService receiverExecutor = Executors.newFixedThreadPool(2);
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
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore8 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore8)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, clockAtomicLong::get);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager clientManager1 =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
             ClientManager clientManager2 =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer clientManager1Producer = new ProducerImpl(clientManager1);
            // 1. 两个请求同时领取同一队列；只有一个能取得唯一消息。
            SendReceipt receipt =
                    clientManager1Producer.send(
                            new Message(TOPIC, "article-1".getBytes(StandardCharsets.UTF_8)));
            MessageQueue messageQueue = receipt.getMessageQueue();
            CountDownLatch startLatch = new CountDownLatch(1);
            Future<List<MessageView>> receiveFuture1 =
                    receiverExecutor.submit(
                            () -> {
                                assertTrue(
                                        "等待信号 start 超时",
                                        startLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
                                return clientManager1.receive(
                                        SEARCH_CONSUMER_GROUP, messageQueue, 1, 1024);
                            });
            Future<List<MessageView>> receiveFuture2 =
                    receiverExecutor.submit(
                            () -> {
                                assertTrue(
                                        "等待信号 start 超时",
                                        startLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
                                return clientManager2.receive(
                                        SEARCH_CONSUMER_GROUP, messageQueue, 1, 1024);
                            });
            startLatch.countDown();
            List<MessageView> firstMessageViewList = receiveFuture1.get(10, TimeUnit.SECONDS);
            List<MessageView> secondMessageViewList = receiveFuture2.get(10, TimeUnit.SECONDS);
            assertEquals(1, firstMessageViewList.size() + secondMessageViewList.size());
            MessageView originalMessageView =
                    firstMessageViewList.isEmpty()
                            ? secondMessageViewList.get(0)
                            : firstMessageViewList.get(0);
            ClientManager successorClientManager =
                    firstMessageViewList.isEmpty() ? clientManager1 : clientManager2;
            assertTrue(
                    successorClientManager
                            .receive(SEARCH_CONSUMER_GROUP, messageQueue, 1, 1024)
                            .isEmpty());

            // 2. 只推进服务端时钟，不 sleep。后一次投递仍指向原消息，投递编号和尝试次数改变。
            clockAtomicLong.addAndGet(Duration.ofSeconds(31).toNanos());
            MessageView replacement =
                    successorClientManager
                            .receive(SEARCH_CONSUMER_GROUP, messageQueue, 1, 1024)
                            .get(0);
            assertEquals(originalMessageView.getMessageId(), replacement.getMessageId());
            assertEquals(2, replacement.getDeliveryAttempt());
            assertNotEquals(originalMessageView.getReceiptHandle(), replacement.getReceiptHandle());
            assertThrows(
                    BadRequestException.class,
                    () ->
                            clientManager1.acknowledge(
                                    SEARCH_CONSUMER_GROUP, originalMessageView.getReceiptHandle()));
            successorClientManager.acknowledge(
                    SEARCH_CONSUMER_GROUP, replacement.getReceiptHandle());
            assertTrue(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
        } finally {
            receiverExecutor.shutdownNow();
            assertTrue(receiverExecutor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    /**
     * 消费者失联不永久占住登记表，失效登记也不能阻止 Broker 关闭。
     */
    @Test
    public void testConsumerRegistrationExpiresWithoutBlockingOtherInstances() throws Exception {
        AtomicLong clockAtomicLong = new AtomicLong();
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
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore9 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore9)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, clockAtomicLong::get)) {
            // 1. 同组可同时登记两个实例；注销一个不注销另一个。
            brokerController
                    .getClientManageProcessor()
                    .heartBeat(SEARCH_CONSUMER_GROUP, TOPIC, "consumer-a");
            brokerController
                    .getClientManageProcessor()
                    .heartBeat(SEARCH_CONSUMER_GROUP, TOPIC, "consumer-b");
            assertEquals(2, brokerController.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            brokerController
                                    .getClientManageProcessor()
                                    .heartBeat(AUDIT_CONSUMER_GROUP, TOPIC, "consumer-b"));
            brokerController.getClientManageProcessor().unregisterClient("consumer-a");
            brokerController.getClientManageProcessor().unregisterClient("consumer-a");
            assertEquals(1, brokerController.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));

            // 2. consumer-b 不再心跳；到期清理后 Broker 可以关闭。
            clockAtomicLong.addAndGet(Duration.ofSeconds(31).toNanos());
            assertEquals(0, brokerController.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));
        }
    }

    // ==================== 启动回滚与局部节点故障 ====================

    /**
     * Broker 身份重复或主题策略不一致时拒绝组装，避免悄悄路由到错误节点。
     */
    @Test
    public void testRejectDuplicateBrokerIdentityAndIncompatiblePolicy() throws Exception {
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
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore10 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig firstBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore10)
                        .brokerName(DUPLICATE_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();
        DefaultMessageStore messageStore11 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig duplicateBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore11)
                        .brokerName(DUPLICATE_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();
        TopicConfig incompatibleFifoTopicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        DefaultMessageStore messageStore12 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig incompatibleBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore12)
                        .brokerName("other-id")
                        .topic(incompatibleFifoTopicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        try (BrokerController brokerController1 = new BrokerController(firstBrokerConfig);
             BrokerController duplicate = new BrokerController(duplicateBrokerConfig);
             BrokerController incompatibleBrokerController =
                     new BrokerController(incompatibleBrokerConfig);
             GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
             GrpcServer duplicateServer = new GrpcServer(duplicate, 0).start();
             GrpcServer incompatibleServer =
                     new GrpcServer(incompatibleBrokerController, 0).start();
             ClientManager duplicateClientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT,
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", duplicateServer.getPort()));
             ClientManager incompatibleClientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT,
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", incompatibleServer.getPort()))) {
            // 1. 两个不同地址不能把自己报告为同一个 Broker。
            assertThrows(
                    IllegalArgumentException.class,
                    () -> duplicateClientManager.getTopicRouteData(TOPIC));

            // 2. 通信客户端只负责地址；首次加载 Topic 路由时才校验该 Topic 的策略。
            assertThrows(
                    IllegalArgumentException.class,
                    () -> incompatibleClientManager.getTopicRouteData(TOPIC));
        }
    }

    /**
     * 一轮心跳同时遇到断连和明确拒绝：两种节点顺序都应报告拒绝，并保留断连信息。
     */
    @Test
    public void testHeartbeatReportsRejectionBeforeTemporaryFailure() throws Exception {
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore13 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig1 =
                BrokerConfig.builder()
                        .messageStore(messageStore13)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .build();
        DefaultMessageStore messageStore14 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig2 =
                BrokerConfig.builder()
                        .messageStore(messageStore14)
                        .brokerName(SECOND_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .build();
        AtomicInteger unavailableCallsAtomicInteger = new AtomicInteger();
        AtomicInteger rejectedCallsAtomicInteger = new AtomicInteger();
        String rejection = "拒绝消费者登记";
        BrokerController unavailableBrokerController =
                new BrokerController(brokerConfig1) {

                    @Override
                    public ClientManageProcessor getClientManageProcessor() {
                        return new ClientManageProcessor(this) {
                            @Override
                            public synchronized void heartBeat(
                                    String group, String topic, String clientId) {
                                unavailableCallsAtomicInteger.incrementAndGet();
                                throw Status.UNAVAILABLE.asRuntimeException();
                            }
                        };
                    }
                };
        BrokerController rejectedBrokerController =
                new BrokerController(brokerConfig2) {

                    @Override
                    public ClientManageProcessor getClientManageProcessor() {
                        return new ClientManageProcessor(this) {
                            @Override
                            public synchronized void heartBeat(
                                    String group, String topic, String clientId) {
                                rejectedCallsAtomicInteger.incrementAndGet();
                                throw new IllegalArgumentException(rejection);
                            }
                        };
                    }
                };

        try (unavailableBrokerController;
             rejectedBrokerController;
             GrpcServer grpcServer1 = new GrpcServer(unavailableBrokerController, 0).start();
             GrpcServer grpcServer2 = new GrpcServer(rejectedBrokerController, 0).start()) {
            InetSocketAddress inetSocketAddress1 =
                    new InetSocketAddress("127.0.0.1", grpcServer1.getPort());
            InetSocketAddress inetSocketAddress2 =
                    new InetSocketAddress("127.0.0.1", grpcServer2.getPort());
            // 先让断连节点出错，再反转访问顺序；每一轮两个节点都收到请求。
            for (List<InetSocketAddress> endpointList :
                    List.of(
                            List.of(inetSocketAddress1, inetSocketAddress2),
                            List.of(inetSocketAddress2, inetSocketAddress1))) {
                try (ClientManager clientManager =
                             BrokerGrpcUtils.createClientManager(
                                     Duration.ofSeconds(2),
                                     endpointList.toArray(InetSocketAddress[]::new))) {
                    BadRequestException badRequestException =
                            assertThrows(
                                    BadRequestException.class,
                                    () ->
                                            clientManager.registerConsumer(
                                                    TOPIC, SEARCH_CONSUMER_GROUP, "consumer"));
                    assertEquals(rejection, badRequestException.getMessage());
                    assertEquals(1, badRequestException.getSuppressed().length);
                    assertTrue(
                            badRequestException.getSuppressed()[0]
                                    instanceof ProxyTimeoutException);
                }
            }
            assertEquals(2, unavailableCallsAtomicInteger.get());
            assertEquals(2, rejectedCallsAtomicInteger.get());
        }
    }

    /**
     * 多节点启动登记部分成功时撤回自己，已运行的其他实例保持登记。
     */
    @Test
    public void testFailedStartupRollsBackOnlyItsOwnRegistration() throws Exception {
        // 每个消费者只缓存并处理一条消息，让并发参与条件在用例中可见。
        ConsumerConfig consumerConfig =
                ConsumerConfig.builder()
                        .consumeWorkerThreadCount(1)
                        .cachedMessageCountPerQueue(1)
                        .receiveBatchSize(1)
                        .build();

        AtomicLong clockAtomicLong = new AtomicLong();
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
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore15 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig firstBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore15)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        BrokerController brokerController1 = new BrokerController(firstBrokerConfig);

        DefaultMessageStore messageStore16 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig secondBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore16)
                        .brokerName(SECOND_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        BrokerController brokerController2 =
                new BrokerController(secondBrokerConfig, clockAtomicLong::get);
        try (GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
             GrpcServer grpcServer2 = new GrpcServer(brokerController2, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()));
             PushConsumer consumer =
                     new PushConsumerImpl(
                             clientManager,
                             TOPIC,
                             SEARCH_CONSUMER_GROUP,
                             view -> ConsumeResult.SUCCESS,
                             consumerConfig)) {
            // 1. 保留另一个实例的登记，随后让第二个 Broker 失联。
            brokerController1
                    .getClientManageProcessor()
                    .heartBeat(SEARCH_CONSUMER_GROUP, TOPIC, "existing-consumer");
            grpcServer2.close();

            // 2. 新实例只能在第一个 Broker 登记成功；启动失败会撤回这一份登记。
            assertThrows(ProxyTimeoutException.class, consumer::start);
            assertEquals(1, brokerController1.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));
        } finally {
            brokerController1.getClientManageProcessor().unregisterClient("existing-consumer");
            clockAtomicLong.addAndGet(Duration.ofSeconds(31).toNanos());
            brokerController1.close();
            brokerController2.close();
        }
    }

    /**
     * 正常消费时一个节点失联，另一个节点仍可消费；发送失败不自动改投。
     */
    @Test
    public void testUnavailableBrokerDoesNotStopHealthyBrokerConsumption() throws Exception {
        // 每个消费者只缓存并处理一条消息，让并发参与条件在用例中可见。
        ConsumerConfig consumerConfig =
                ConsumerConfig.builder()
                        .consumeWorkerThreadCount(1)
                        .cachedMessageCountPerQueue(1)
                        .receiveBatchSize(1)
                        .build();

        AtomicLong clockAtomicLong = new AtomicLong();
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
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(TOPIC)
                        .build();
        DefaultMessageStore messageStore17 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig firstBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore17)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        BrokerController brokerController1 =
                new BrokerController(firstBrokerConfig, clockAtomicLong::get);

        DefaultMessageStore messageStore18 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig secondBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore18)
                        .brokerName(SECOND_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .maxMessageBytes(1024)
                        .build();

        BrokerController brokerController2 = new BrokerController(secondBrokerConfig);
        try (GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
             GrpcServer grpcServer2 = new GrpcServer(brokerController2, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()));
             ClientManager healthyPublisherClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(2),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()))) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            Producer healthyPublisherClientManagerProducer =
                    new ProducerImpl(healthyPublisherClientManager);
            CountDownLatch consumedLatch = new CountDownLatch(1);
            try (PushConsumer consumer =
                         new PushConsumerImpl(
                                 clientManager,
                                 TOPIC,
                                 SEARCH_CONSUMER_GROUP,
                                 view -> {
                                     consumedLatch.countDown();
                                     return ConsumeResult.SUCCESS;
                                 },
                                 consumerConfig)) {
                // 1. 启动时两节点正常；之后关闭第一个节点的网络，不清空任何存储。
                consumer.start();
                grpcServer1.close();
                assertThrows(
                        ProxyTimeoutException.class,
                        () ->
                                clientManagerProducer.send(
                                        new Message(
                                                TOPIC,
                                                "uncertain".getBytes(StandardCharsets.UTF_8))));
                assertEquals(0, brokerController2.getStoredMessageCount());

                // 2. 显式向健康节点发送。接收线程记录故障，但继续遍历其他节点。
                SendReceipt receipt =
                        healthyPublisherClientManagerProducer.send(
                                new Message(TOPIC, "healthy".getBytes(StandardCharsets.UTF_8)));
                assertTrue("等待消息处理完成超时", consumedLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
                assertTrue(
                        brokerController2.awaitAcknowledged(SEARCH_CONSUMER_GROUP, receipt, WAIT));
                Throwable throwable = consumer.awaitFailure(WAIT);
                assertTrue(throwable instanceof ProxyTimeoutException);
            }
        } finally {
            clockAtomicLong.addAndGet(Duration.ofSeconds(31).toNanos());
            brokerController1.close();
            brokerController2.close();
        }
    }

    /**
     * 每个实例仅在首次回调报告已进入；共享计数集合用于断言，不参与消息传递。
     */
    private MessageListener createBlockingMessageListener(
            CountDownLatch enteredLatch,
            CountDownLatch releaseLatch,
            CountDownLatch consumedLatch,
            Map<String, AtomicInteger> body2Count,
            Set<String> threadNameSet) {
        AtomicBoolean firstCallbackFlagAtomicBoolean = new AtomicBoolean(true);
        return view -> {
            if (firstCallbackFlagAtomicBoolean.compareAndSet(true, false)) {
                threadNameSet.add(Thread.currentThread().getName());
                enteredLatch.countDown();
            }
            assertTrue("等待放行信号超时", releaseLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
            String body = new String(view.getMessage().getBody(), StandardCharsets.UTF_8);
            body2Count.computeIfAbsent(body, ignored -> new AtomicInteger()).incrementAndGet();
            consumedLatch.countDown();
            return ConsumeResult.SUCCESS;
        };
    }
}
