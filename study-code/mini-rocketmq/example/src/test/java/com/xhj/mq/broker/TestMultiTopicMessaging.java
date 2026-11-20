package com.xhj.mq.broker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.exception.BadRequestException;
import com.xhj.mq.client.java.impl.ClientManager;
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
import com.xhj.mq.proxy.common.ProxyException;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.store.MessageStore;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.StoreTestUtils;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * TestMultiTopicMessaging
 *
 * @author XJks
 * @description 一个 Broker 同时承载普通、顺序、定时 Topic；先走网络链路，再验证并发消费与磁盘恢复。
 * <p>从 {@link BrokerConfig#topics} 建立多个 {@link TopicConfig}，客户端查询目标 Topic，
 * {@link RpcClientImpl#sendMessage} → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)}
 * → 按 Topic 选择队列 → {@link MessageStore#putMessage(MessageQueue, Message)}。
 * 消费者通过 {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int, long)} 领取，
 * Broker 按队列所属 Topic 决定普通或 FIFO 规则；不同 Topic 的 Queue 0 不是同一个队列。
 */
public class TestMultiTopicMessaging {

    /**
     * 事件消息使用的 Topic。
     */
    private static final String EVENTS_TOPIC = "events";

    /**
     * 文章消息使用的 Topic。
     */
    private static final String ARTICLES_TOPIC = "articles";

    /**
     * 商品消息使用的 Topic。
     */
    private static final String PRODUCTS_TOPIC = "products";

    /**
     * 文章变更通知使用的 Topic。
     */
    private static final String ARTICLE_CHANGE_TOPIC = "article-change";

    /**
     * FIFO 状态通知使用的 Topic。
     */
    private static final String ORDER_STATUS_TOPIC = "order-status";

    /**
     * 定时检查消息使用的 Topic。
     */
    private static final String PAYMENT_TIMEOUT_TOPIC = "payment-timeout";

    /**
     * 本类主要消费者组的名称。
     */
    private static final String SEARCH_CONSUMER_GROUP = "search";

    /**
     * 用于验证进度隔离的另一个消费者组。
     */
    private static final String AUDIT_CONSUMER_GROUP = "audit";

    /**
     * 未配置的 Topic，用于验证不存在的路由。
     */
    private static final String MISSING_TOPIC = "missing";

    /**
     * 订单状态通知使用的 FIFO 消息组。
     */
    private static final String ORDER_MESSAGE_GROUP = "order-1";

    /**
     * 定时检查消息的文本正文。
     */
    private static final String PAYMENT_TIMEOUT_TEXT = "支付超时检查";

    /**
     * 隔离每个测试的磁盘数据，JUnit 在测试结束后清理。
     */
    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 网络和线程等待上限；定时消息用可控时钟，不靠睡眠推进。
     */
    private static final Duration WAIT = Duration.ofSeconds(10);

    /**
     * 多 Topic 实验的固定节点名称，重启时保持一致。
     */
    private static final String BROKER_NAME = "broker-topics";

    /**
     * 死信恢复实验的固定节点名称。
     */
    private static final String DEAD_LETTER_BROKER_NAME = "dead-letters";

    /**
     * 首次处理失败后即可进入死信，用例不依赖重试计时。
     */
    private static final int DEAD_LETTER_MAX_ATTEMPTS = 1;

    // ==================== 一个 Broker 上的多种 Topic ====================

    /**
     * 同一端口按 Topic 返回不同配置；普通消息不等待前条确认，FIFO 等待，定时消息等待到期。
     */
    @Test
    public void testOneBrokerServesNormalFifoAndDelayTopics() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articleChangeTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLE_CHANGE_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig orderStatusTopicConfig =
                TopicConfig.builder()
                        .topicName(ORDER_STATUS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        TopicConfig paymentTimeoutTopicConfig =
                TopicConfig.builder()
                        .topicName(PAYMENT_TIMEOUT_TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList =
                List.of(
                        articleChangeTopicConfig,
                        orderStatusTopicConfig,
                        paymentTimeoutTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(searchConsumerGroupConfig, auditConsumerGroupConfig);

        // 1. 服务端只启动一次；一个通信客户端查询三个 Topic，复用同一 Channel。
        AtomicLong clockAtomicLong = new AtomicLong(1_000);
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, System::nanoTime, clockAtomicLong::get);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            assertEquals(
                    MessageType.NORMAL,
                    clientManager.getTopicRouteData(ARTICLE_CHANGE_TOPIC).getMessageType());
            assertEquals(
                    MessageType.FIFO,
                    clientManager.getTopicRouteData(ORDER_STATUS_TOPIC).getMessageType());
            assertEquals(
                    MessageType.DELAY,
                    clientManager.getTopicRouteData(PAYMENT_TIMEOUT_TOPIC).getMessageType());
            assertEquals(3, brokerController.getMessageQueues().size());

            // 2. 每个 Topic 都有 Queue 0、offset 0；完整队列身份使它们互不覆盖。
            SendReceipt article =
                    clientManagerProducer.send(
                            new Message(
                                    ARTICLE_CHANGE_TOPIC, "文章更新".getBytes(StandardCharsets.UTF_8)));
            SendReceipt order =
                    clientManagerProducer.send(
                            new Message(
                                    ORDER_STATUS_TOPIC,
                                    "订单创建".getBytes(StandardCharsets.UTF_8),
                                    ORDER_MESSAGE_GROUP));
            SendReceipt timeout =
                    clientManagerProducer.send(
                            Message.scheduled(
                                    PAYMENT_TIMEOUT_TOPIC,
                                    PAYMENT_TIMEOUT_TEXT.getBytes(StandardCharsets.UTF_8),
                                    Instant.ofEpochMilli((11_000))));
            clientManagerProducer.send(
                    new Message(ARTICLE_CHANGE_TOPIC, "文章再次更新".getBytes(StandardCharsets.UTF_8)));
            clientManagerProducer.send(
                    new Message(
                            ORDER_STATUS_TOPIC,
                            "订单支付".getBytes(StandardCharsets.UTF_8),
                            ORDER_MESSAGE_GROUP));
            for (SendReceipt receipt : List.of(article, order, timeout)) {
                assertEquals(0, receipt.getMessageQueue().getQueueId());
                assertEquals(0, receipt.getOffset());
            }
            assertNotEquals(article.getMessageQueue(), order.getMessageQueue());
            assertNotEquals(order.getMessageQueue(), timeout.getMessageQueue());

            // 3. 同组下，普通消息的前一条未确认，也能领取后一条；FIFO 的后一批不能越过前一批。
            MessageView firstArticle =
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, article.getMessageQueue(), 1, 1024)
                            .get(0);
            MessageView secondArticle =
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, article.getMessageQueue(), 1, 1024)
                            .get(0);
            MessageView firstOrder =
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, order.getMessageQueue(), 1, 1024)
                            .get(0);
            assertTrue(
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, order.getMessageQueue(), 1, 1024)
                            .isEmpty());
            assertTrue(
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, timeout.getMessageQueue(), 1, 1024)
                            .isEmpty());
            assertEquals(
                    "文章更新",
                    new String(firstArticle.getMessage().getBody(), StandardCharsets.UTF_8));
            assertEquals(
                    "文章再次更新",
                    new String(secondArticle.getMessage().getBody(), StandardCharsets.UTF_8));
            assertEquals(
                    "订单创建", new String(firstOrder.getMessage().getBody(), StandardCharsets.UTF_8));

            // 4. 只确认 FIFO 的第一条，下一条才允许领取；此操作不改变其他 Topic 的消费进度。
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, firstOrder.getReceiptHandle());
            MessageView secondOrder =
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, order.getMessageQueue(), 1, 1024)
                            .get(0);
            assertEquals(
                    "订单支付", new String(secondOrder.getMessage().getBody(), StandardCharsets.UTF_8));
            assertFalse(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, article));
            assertFalse(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, timeout));
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, firstArticle.getReceiptHandle());
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, secondArticle.getReceiptHandle());
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, secondOrder.getReceiptHandle());

            // 5. 推进毫秒时钟，Broker 放行原定时记录，不重新追加一条消息。
            clockAtomicLong.set(11_000);
            brokerController.runDelayedMessageReleaseTask();
            MessageView timeoutMessage =
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, timeout.getMessageQueue(), 1, 1024)
                            .get(0);
            assertEquals(timeout.getMessageId(), timeoutMessage.getMessageId());
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, timeoutMessage.getReceiptHandle());
            assertEquals(5, brokerController.getStoredMessageCount());
            assertEquals(0, brokerController.getUnacknowledgedMessageCount(SEARCH_CONSUMER_GROUP));
            assertEquals(5, brokerController.getUnacknowledgedMessageCount(AUDIT_CONSUMER_GROUP));
        }
    }

    /**
     * 每个 Topic 的轮询位置独立；向另一个 Topic 发送消息不会推进本 Topic 的轮询。
     */
    @Test
    public void testRoundRobinPositionBelongsToEachTopic() throws Exception {
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .topic(PRODUCTS_TOPIC)
                        .build();
        TopicConfig articlesTopicConfig =
                TopicConfig.builder().topicName(ARTICLES_TOPIC).queueCount(2).build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder().topicName(PRODUCTS_TOPIC).queueCount(3).build();

        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .consumerGroup(searchConsumerGroupConfig)
                        .topic(articlesTopicConfig)
                        .topic(productsTopicConfig)
                        .build();
        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            // 1. 两个 Topic 各发送一条，它们均从自己的 Queue 0 开始。
            assertEquals(
                    0,
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            ARTICLES_TOPIC, "文章一".getBytes(StandardCharsets.UTF_8)))
                            .getMessageQueue()
                            .getQueueId());
            assertEquals(
                    0,
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            PRODUCTS_TOPIC, "商品一".getBytes(StandardCharsets.UTF_8)))
                            .getMessageQueue()
                            .getQueueId());

            // 2. articles 只有两个队列，products 有三个；各自按配置回绕。
            assertEquals(
                    1,
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            ARTICLES_TOPIC, "文章二".getBytes(StandardCharsets.UTF_8)))
                            .getMessageQueue()
                            .getQueueId());
            assertEquals(
                    0,
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            ARTICLES_TOPIC, "文章三".getBytes(StandardCharsets.UTF_8)))
                            .getMessageQueue()
                            .getQueueId());
            assertEquals(
                    1,
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            PRODUCTS_TOPIC, "商品二".getBytes(StandardCharsets.UTF_8)))
                            .getMessageQueue()
                            .getQueueId());
            assertEquals(
                    2,
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            PRODUCTS_TOPIC, "商品三".getBytes(StandardCharsets.UTF_8)))
                            .getMessageQueue()
                            .getQueueId());
        }
    }

    /**
     * 普通 Topic 的两个监听器可以同时执行；另一个 FIFO Topic 仍按同一消息组顺序执行。
     */
    @Test
    public void testConcurrentNormalConsumptionDoesNotBlockFifoTopic() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articleChangeTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLE_CHANGE_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig orderStatusTopicConfig =
                TopicConfig.builder()
                        .topicName(ORDER_STATUS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        TopicConfig paymentTimeoutTopicConfig =
                TopicConfig.builder()
                        .topicName(PAYMENT_TIMEOUT_TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList =
                List.of(
                        articleChangeTopicConfig,
                        orderStatusTopicConfig,
                        paymentTimeoutTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(searchConsumerGroupConfig, auditConsumerGroupConfig);

        CountDownLatch normalEnteredLatch = new CountDownLatch(2);
        CountDownLatch fifoEnteredLatch = new CountDownLatch(1);
        CountDownLatch releaseLatch = new CountDownLatch(1);
        CountDownLatch completedLatch = new CountDownLatch(4);
        List<String> consumeOrderList = new CopyOnWriteArrayList<>();

        // 1. 两种消息类型共享 Broker，不共享消费者线程池和 Topic 队列。
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            clientManagerProducer.send(
                    new Message(ARTICLE_CHANGE_TOPIC, "文章一".getBytes(StandardCharsets.UTF_8)));
            clientManagerProducer.send(
                    new Message(ARTICLE_CHANGE_TOPIC, "文章二".getBytes(StandardCharsets.UTF_8)));
            clientManagerProducer.send(
                    new Message(
                            ORDER_STATUS_TOPIC,
                            "订单创建".getBytes(StandardCharsets.UTF_8),
                            ORDER_MESSAGE_GROUP));
            clientManagerProducer.send(
                    new Message(
                            ORDER_STATUS_TOPIC,
                            "订单支付".getBytes(StandardCharsets.UTF_8),
                            ORDER_MESSAGE_GROUP));

            try (PushConsumer normalConsumer =
                         new PushConsumerImpl(
                                 clientManager,
                                 ARTICLE_CHANGE_TOPIC,
                                 SEARCH_CONSUMER_GROUP,
                                 view -> {
                                     normalEnteredLatch.countDown();
                                     assertTrue(
                                             "等待放行信号超时",
                                             releaseLatch.await(
                                                     WAIT.toNanos(), TimeUnit.NANOSECONDS));
                                     completedLatch.countDown();
                                     return ConsumeResult.SUCCESS;
                                 },
                                 2,
                                 8);
                 PushConsumer fifoConsumer =
                         new PushConsumerImpl(
                                 clientManager,
                                 ORDER_STATUS_TOPIC,
                                 SEARCH_CONSUMER_GROUP,
                                 view -> {
                                     consumeOrderList.add(
                                             new String(
                                                     view.getMessage().getBody(),
                                                     StandardCharsets.UTF_8));
                                     fifoEnteredLatch.countDown();
                                     assertTrue(
                                             "等待放行信号超时",
                                             releaseLatch.await(
                                                     WAIT.toNanos(), TimeUnit.NANOSECONDS));
                                     completedLatch.countDown();
                                     return ConsumeResult.SUCCESS;
                                 },
                                 2,
                                 8)) {
                try {
                    // 2. 用门闩证明普通消息确实并行，不依赖日志先后或随机 sleep。
                    normalConsumer.start();
                    fifoConsumer.start();
                    assertTrue(
                            "等待信号 normalEntered 超时",
                            normalEnteredLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
                    assertTrue(
                            "等待信号 fifoEntered 超时",
                            fifoEnteredLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
                    assertEquals(List.of("订单创建"), consumeOrderList);
                    assertEquals(
                            2, brokerController.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));
                } finally {
                    releaseLatch.countDown();
                }
                assertTrue(
                        "等待信号 completed 超时",
                        completedLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
            }

            // 3. 消费者关闭会等待确认完成；FIFO 的支付消息只能在创建消息之后执行。
            assertEquals(List.of("订单创建", "订单支付"), consumeOrderList);
            assertEquals(0, brokerController.getUnacknowledgedMessageCount(SEARCH_CONSUMER_GROUP));
            assertEquals(4, brokerController.getUnacknowledgedMessageCount(AUDIT_CONSUMER_GROUP));
        }
    }

    // ==================== 不同 Topic 的独立恢复 ====================

    /**
     * 同号队列的正文、确认与首次定时时间在磁盘重启后仍分别属于原 Topic。
     */
    @Test
    public void testDiskRestartRestoresEachTopicWithoutMixingQueueZero() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articleChangeTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLE_CHANGE_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig orderStatusTopicConfig =
                TopicConfig.builder()
                        .topicName(ORDER_STATUS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        TopicConfig paymentTimeoutTopicConfig =
                TopicConfig.builder()
                        .topicName(PAYMENT_TIMEOUT_TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList =
                List.of(
                        articleChangeTopicConfig,
                        orderStatusTopicConfig,
                        paymentTimeoutTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(searchConsumerGroupConfig, auditConsumerGroupConfig);

        Path directory = temporary.newFolder().toPath();
        AtomicLong clockAtomicLong = new AtomicLong(1_000);
        SendReceipt article;
        SendReceipt order;
        SendReceipt timeout;
        MessageView previousOrder;

        // 1. 三个 Topic 都使用 Queue 0；只确认文章，订单领取后尚未确认，定时消息尚未到期。
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, System::nanoTime, clockAtomicLong::get)) {
            article =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            ARTICLE_CHANGE_TOPIC,
                                            "文章原文".getBytes(StandardCharsets.UTF_8)));
            order =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            ORDER_STATUS_TOPIC,
                                            "订单原文".getBytes(StandardCharsets.UTF_8),
                                            ORDER_MESSAGE_GROUP));
            timeout =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    Message.scheduled(
                                            PAYMENT_TIMEOUT_TOPIC,
                                            PAYMENT_TIMEOUT_TEXT.getBytes(StandardCharsets.UTF_8),
                                            Instant.ofEpochMilli((11_000))));
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(
                            SEARCH_CONSUMER_GROUP,
                            brokerController
                                    .getPopMessageProcessor()
                                    .receiveMessage(
                                            SEARCH_CONSUMER_GROUP, article.getMessageQueue(), 1)
                                    .get(0)
                                    .getReceiptHandle());
            previousOrder =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, order.getMessageQueue(), 1)
                            .get(0);
        }

        // 2. 重新打开同一个存储目录；先前确认只作用于文章，不影响另外两个 Topic。
        DefaultMessageStore reopenedMessageStore = new DefaultMessageStore(directory);
        BrokerConfig reopenedBrokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(reopenedMessageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController1 =
                     new BrokerController(
                             reopenedBrokerConfig, System::nanoTime, clockAtomicLong::get)) {
            assertTrue(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, article));
            assertFalse(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, order));
            assertFalse(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, timeout));
            assertTrue(
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, article.getMessageQueue(), 1)
                            .isEmpty());
            MessageView auditMessage =
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(AUDIT_CONSUMER_GROUP, article.getMessageQueue(), 1)
                            .get(0);
            assertEquals(
                    "文章原文",
                    new String(auditMessage.getMessage().getBody(), StandardCharsets.UTF_8));
            MessageView restoredOrder =
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, order.getMessageQueue(), 1)
                            .get(0);
            assertEquals(order.getMessageId(), restoredOrder.getMessageId());
            assertEquals(
                    "订单原文",
                    new String(restoredOrder.getMessage().getBody(), StandardCharsets.UTF_8));
            assertEquals(2, restoredOrder.getDeliveryAttempt());
            assertThrows(
                    ProxyException.class,
                    () ->
                            brokerController1
                                    .getAckMessageProcessor()
                                    .ackMessage(
                                            SEARCH_CONSUMER_GROUP,
                                            previousOrder.getReceiptHandle()));
            assertTrue(
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, timeout.getMessageQueue(), 1)
                            .isEmpty());

            // 3. 只有时间到期才放行原定时消息，恢复不会把它当作普通消息提前返回。
            clockAtomicLong.set(11_000);
            brokerController1.runDelayedMessageReleaseTask();
            assertEquals(
                    timeout.getMessageId(),
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(SEARCH_CONSUMER_GROUP, timeout.getMessageQueue(), 1)
                            .get(0)
                            .getMessageId());
            assertEquals(3, brokerController1.getStoredMessageCount());
        }
    }

    /**
     * 各 Topic 的轮询位置分别保存；配置列表换个顺序也不能改变队列身份。
     */
    @Test
    public void testDiskRestartRestoresIndependentRoundRobinPositions() throws Exception {
        Path directory = temporary.newFolder().toPath();
        TopicConfig articles =
                TopicConfig.builder().topicName(ARTICLES_TOPIC).queueCount(2).build();
        TopicConfig products =
                TopicConfig.builder().topicName(PRODUCTS_TOPIC).queueCount(3).build();

        // 1. 文章发送一次，商品发送两次：下次分别应选 Queue 1、Queue 2。
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .topic(PRODUCTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);

        BrokerConfig originalBrokerConfig =
                BrokerConfig.builder()
                        .brokerName("round-robin")
                        .consumerGroup(searchConsumerGroupConfig)
                        .messageStore(messageStore)
                        .topic(articles)
                        .topic(products)
                        .build();
        try (BrokerController brokerController = new BrokerController(originalBrokerConfig)) {
            brokerController
                    .getSendMessageProcessor()
                    .sendMessage(
                            new Message(ARTICLES_TOPIC, "文章一".getBytes(StandardCharsets.UTF_8)));
            brokerController
                    .getSendMessageProcessor()
                    .sendMessage(
                            new Message(PRODUCTS_TOPIC, "商品一".getBytes(StandardCharsets.UTF_8)));
            brokerController
                    .getSendMessageProcessor()
                    .sendMessage(
                            new Message(PRODUCTS_TOPIC, "商品二".getBytes(StandardCharsets.UTF_8)));
        }

        // 2. 反转配置中的 Topic 顺序，仍按名称恢复各自的轮询位置与正文。

        DefaultMessageStore reopenedMessageStore = new DefaultMessageStore(directory);

        BrokerConfig reordered =
                BrokerConfig.builder()
                        .brokerName("round-robin")
                        .consumerGroup(searchConsumerGroupConfig)
                        .messageStore(reopenedMessageStore)
                        .topic(products)
                        .topic(articles)
                        .build();
        try (BrokerController brokerController1 = new BrokerController(reordered)) {
            assertEquals(
                    1,
                    brokerController1
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            ARTICLES_TOPIC, "文章二".getBytes(StandardCharsets.UTF_8)))
                            .getMessageQueue()
                            .getQueueId());
            assertEquals(
                    2,
                    brokerController1
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            PRODUCTS_TOPIC, "商品三".getBytes(StandardCharsets.UTF_8)))
                            .getMessageQueue()
                            .getQueueId());
            MessageView restoredArticle =
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP,
                                    brokerController1.getMessageQueues(ARTICLES_TOPIC).get(0),
                                    1)
                            .get(0);
            assertEquals(
                    "文章一",
                    new String(restoredArticle.getMessage().getBody(), StandardCharsets.UTF_8));
            MessageView restoredProduct =
                    brokerController1
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP,
                                    brokerController1.getMessageQueues(PRODUCTS_TOPIC).get(0),
                                    1)
                            .get(0);
            assertEquals(
                    "商品一",
                    new String(restoredProduct.getMessage().getBody(), StandardCharsets.UTF_8));
        }
    }

    // ==================== Topic 定义与类型校验 ====================

    /**
     * 类型不符与未知 Topic 都拒绝，不能悄悄套用其他 Topic 的默认类型。
     */
    @Test
    public void testUnknownTopicAndWrongMessageTypeAreRejected() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articleChangeTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLE_CHANGE_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig orderStatusTopicConfig =
                TopicConfig.builder()
                        .topicName(ORDER_STATUS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        TopicConfig paymentTimeoutTopicConfig =
                TopicConfig.builder()
                        .topicName(PAYMENT_TIMEOUT_TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList =
                List.of(
                        articleChangeTopicConfig,
                        orderStatusTopicConfig,
                        paymentTimeoutTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(searchConsumerGroupConfig, auditConsumerGroupConfig);

        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            // 1. 客户端检查 FIFO 消息组，Broker 继续按目标 Topic 的类型校验生产者内容。
            IllegalArgumentException illegalArgumentException =
                    assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    clientManagerProducer.send(
                                            new Message(
                                                    ORDER_STATUS_TOPIC,
                                                    "缺少消息组".getBytes(StandardCharsets.UTF_8))));
            assertEquals("FIFO 必须指定 messageGroup", illegalArgumentException.getMessage());
            assertThrows(
                    BadRequestException.class,
                    () ->
                            clientManagerProducer.send(
                                    new Message(
                                            ARTICLE_CHANGE_TOPIC,
                                            new byte[]{1},
                                            ORDER_MESSAGE_GROUP)));
            assertThrows(
                    BadRequestException.class,
                    () ->
                            clientManagerProducer.send(
                                    new Message(
                                            PAYMENT_TIMEOUT_TOPIC,
                                            "缺少时间".getBytes(StandardCharsets.UTF_8))));

            // 2. 不存在的 Topic 不自动创建；同一通信客户端能够访问不同类型的 Topic。
            assertThrows(
                    IllegalArgumentException.class,
                    () -> clientManager.getTopicRouteData(MISSING_TOPIC));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            brokerController
                                    .getSendMessageProcessor()
                                    .sendMessage(
                                            new Message(
                                                    MISSING_TOPIC,
                                                    "未知主题".getBytes(StandardCharsets.UTF_8))));
            assertTrue(
                    clientManager
                            .receive(
                                    SEARCH_CONSUMER_GROUP,
                                    clientManager
                                            .getTopicRouteData(ORDER_STATUS_TOPIC)
                                            .getMessageQueues()
                                            .get(0),
                                    1,
                                    1024)
                            .isEmpty());
            assertEquals(0, brokerController.getStoredMessageCount());
        }
    }

    /**
     * 同名 Topic 配置不能覆盖前一个；空 Topic 列表与非法队列数量也拒绝。
     */
    @Test
    public void testInvalidTopicDefinitionsAreRejected() throws Exception {
        TopicConfig topicConfig = TopicConfig.builder().topicName(EVENTS_TOPIC).build();
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    SubscriptionGroupConfig searchConsumerGroupConfig =
                            SubscriptionGroupConfig.builder()
                                    .groupName(SEARCH_CONSUMER_GROUP)
                                    .topic(EVENTS_TOPIC)
                                    .build();
                    DefaultMessageStore messageStore2 =
                            new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
                    BrokerConfig brokerConfig =
                            BrokerConfig.builder()
                                    .messageStore(messageStore2)
                                    .consumerGroup(searchConsumerGroupConfig)
                                    .topic(topicConfig)
                                    .topic(topicConfig)
                                    .build();
                    new BrokerController(brokerConfig);
                });
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    SubscriptionGroupConfig searchConsumerGroupConfig =
                            SubscriptionGroupConfig.builder()
                                    .groupName(SEARCH_CONSUMER_GROUP)
                                    .topic(EVENTS_TOPIC)
                                    .build();
                    DefaultMessageStore messageStore3 =
                            new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
                    BrokerConfig brokerConfig =
                            BrokerConfig.builder()
                                    .messageStore(messageStore3)
                                    .consumerGroup(searchConsumerGroupConfig)
                                    .build();
                    new BrokerController(brokerConfig);
                });
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    SubscriptionGroupConfig searchConsumerGroupConfig =
                            SubscriptionGroupConfig.builder()
                                    .groupName(SEARCH_CONSUMER_GROUP)
                                    .topic(EVENTS_TOPIC)
                                    .build();
                    TopicConfig eventsTopicConfig =
                            TopicConfig.builder().topicName(EVENTS_TOPIC).queueCount(0).build();
                    DefaultMessageStore messageStore4 =
                            new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
                    BrokerConfig brokerConfig =
                            BrokerConfig.builder()
                                    .messageStore(messageStore4)
                                    .consumerGroup(searchConsumerGroupConfig)
                                    .topic(eventsTopicConfig)
                                    .build();
                    new BrokerController(brokerConfig);
                });
    }

    /**
     * 修改某一个 Topic 的类型不能按原文件继续运行，也不能覆盖保存的数据。
     */
    @Test
    public void testDiskRestartRejectsChangedTopicType() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articleChangeTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLE_CHANGE_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig orderStatusTopicConfig =
                TopicConfig.builder()
                        .topicName(ORDER_STATUS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        TopicConfig paymentTimeoutTopicConfig =
                TopicConfig.builder()
                        .topicName(PAYMENT_TIMEOUT_TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList =
                List.of(
                        articleChangeTopicConfig,
                        orderStatusTopicConfig,
                        paymentTimeoutTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLE_CHANGE_TOPIC)
                        .topic(ORDER_STATUS_TOPIC)
                        .topic(PAYMENT_TIMEOUT_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(searchConsumerGroupConfig, auditConsumerGroupConfig);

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
                    .sendMessage(
                            new Message(
                                    ARTICLE_CHANGE_TOPIC, "保留原文".getBytes(StandardCharsets.UTF_8)));
        }
        Path file = directory.resolve("checkpoint.json");
        String saved = Files.readString(file);

        DefaultMessageStore candidateMessageStore = new DefaultMessageStore(directory);
        TopicConfig incompatibleArticleTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLE_CHANGE_TOPIC)
                        .messageType(MessageType.FIFO)
                        .build();

        BrokerConfig changed =
                BrokerConfig.builder()
                        .brokerName("broker-topics")
                        .consumerGroup(searchConsumerGroupConfig)
                        .consumerGroup(auditConsumerGroupConfig)
                        .messageStore(candidateMessageStore)
                        .topic(incompatibleArticleTopicConfig)
                        .topic(orderStatusTopicConfig)
                        .topic(paymentTimeoutTopicConfig)
                        .build();
        assertThrows(IllegalArgumentException.class, () -> new BrokerController(changed));
        assertEquals(saved, Files.readString(file));
    }
}
