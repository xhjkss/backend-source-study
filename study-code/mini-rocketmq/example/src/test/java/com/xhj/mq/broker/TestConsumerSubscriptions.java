package com.xhj.mq.broker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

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
import com.xhj.mq.model.store.BrokerState;
import com.xhj.mq.protocol.Code;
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
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * TestConsumerSubscriptions
 *
 * @author XJks
 * @description 从组订阅哪些 Topic 出发，验证独立消费、网络校验、并发领取和磁盘恢复。
 * <p>完整链路：{@link SubscriptionGroupConfig} 声明订阅 → {@link BrokerController#BrokerController(BrokerConfig)}
 * 建立组的队列状态 → {@link RpcClientImpl} 查询目标 Topic →
 * {@link com.xhj.mq.broker.processor.ClientManageProcessor#heartBeat(String, String, String)} 校验心跳 →
 * {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int, long)} 领取 →
 * {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage} 只确认指定组 → {@link MessageStore#save} 保存订阅与进度。
 * <p>search 订阅文章和商品，audit 只订阅文章，inventory 只订阅商品；组不是 Broker 的默认身份。
 */
public class TestConsumerSubscriptions {

    /**
     * 文章消息使用的 Topic。
     */
    private static final String ARTICLES_TOPIC = "articles";

    /**
     * 商品消息使用的 Topic。
     */
    private static final String PRODUCTS_TOPIC = "products";

    /**
     * 本类主要消费者组的名称。
     */
    private static final String SEARCH_CONSUMER_GROUP = "search";

    /**
     * 用于验证进度隔离的另一个消费者组。
     */
    private static final String AUDIT_CONSUMER_GROUP = "audit";

    /**
     * 用于验证不同订阅关系的消费者组。
     */
    private static final String INVENTORY_CONSUMER_GROUP = "inventory";

    /**
     * JUnit 为每个用例隔离磁盘目录。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 网络与线程等待上限；不使用 sleep 猜测执行先后。
     */
    private static final Duration WAIT = Duration.ofSeconds(10);

    /**
     * 订阅实验的固定节点名称，正常重启与非法配置校验均使用它。
     */
    private static final String BROKER_NAME = "subscriptions";

    /**
     * 最多处理一次，便于观察不同消费组的死信与进度隔离。
     */
    private static final int MAX_ATTEMPTS = 1;

    // ==================== 订阅关系决定哪些组跟踪消息 ====================

    /**
     * 一组可以订阅多个 Topic；同一 Topic 可以有多个组，各组单独确认。
     */
    @Test
    public void testSubscriptionsDetermineWhichMessagesEachGroupTracks() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articlesTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLES_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder()
                        .topicName(PRODUCTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .topic(PRODUCTS_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .build();
        SubscriptionGroupConfig inventoryConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(INVENTORY_CONSUMER_GROUP)
                        .topic(PRODUCTS_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(
                        searchConsumerGroupConfig,
                        auditConsumerGroupConfig,
                        inventoryConsumerGroupConfig);

        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            // 1. 两个 Topic 都写一条消息，正文各保存一份。
            SendReceipt article =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            ARTICLES_TOPIC,
                                            "文章改名".getBytes(StandardCharsets.UTF_8)));
            SendReceipt product =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            PRODUCTS_TOPIC,
                                            "商品调价".getBytes(StandardCharsets.UTF_8)));
            assertEquals(2, brokerController.getStoredMessageCount());
            assertEquals(
                    Set.of(SEARCH_CONSUMER_GROUP, AUDIT_CONSUMER_GROUP),
                    brokerController.getConsumerGroups(ARTICLES_TOPIC));
            assertEquals(
                    Set.of(SEARCH_CONSUMER_GROUP, INVENTORY_CONSUMER_GROUP),
                    brokerController.getConsumerGroups(PRODUCTS_TOPIC));
            assertEquals(2, brokerController.getUnacknowledgedMessageCount(SEARCH_CONSUMER_GROUP));
            assertEquals(1, brokerController.getUnacknowledgedMessageCount(AUDIT_CONSUMER_GROUP));
            assertEquals(
                    1, brokerController.getUnacknowledgedMessageCount(INVENTORY_CONSUMER_GROUP));

            // 2. 搜索组确认文章，审计组的文章仍待处理；商品也不会被连带确认。
            MessageView messageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, article.getMessageQueue(), 1, 1024)
                            .get(0);
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
            assertTrue(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, article));
            assertFalse(brokerController.isAcknowledged(AUDIT_CONSUMER_GROUP, article));
            assertFalse(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, product));
            assertEquals(1, brokerController.getUnacknowledgedMessageCount(SEARCH_CONSUMER_GROUP));
            assertEquals(1, brokerController.getUnacknowledgedMessageCount(AUDIT_CONSUMER_GROUP));

            // 3. 未订阅不是“没有新消息”；Broker 必须明确拒绝，而不是返回空批次。
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            brokerController
                                    .getPopMessageProcessor()
                                    .receiveMessage(
                                            AUDIT_CONSUMER_GROUP,
                                            product.getMessageQueue(),
                                            1,
                                            1024));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> brokerController.isAcknowledged(AUDIT_CONSUMER_GROUP, product));
        }
    }

    /**
     * 未订阅的 Topic 不给现有组增加待处理记录，但生产者仍可正常写入。
     */
    @Test
    public void testTopicWithoutSubscribersDoesNotCreateGroupProgress() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articlesTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLES_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder()
                        .topicName(PRODUCTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);

        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(auditConsumerGroupConfig);

        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();
        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            // 1. 商品 Topic 存在，但审计组只关注文章。
            SendReceipt receipt =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            PRODUCTS_TOPIC,
                                            "商品新增".getBytes(StandardCharsets.UTF_8)));
            assertEquals(1, brokerController.getStoredMessageCount());
            assertEquals(0, brokerController.getUnacknowledgedMessageCount(AUDIT_CONSUMER_GROUP));
            assertTrue(brokerController.getConsumerGroups(PRODUCTS_TOPIC).isEmpty());

            // 2. 原始正文可以直接读取；不借用审计组的状态定位消息。
            assertEquals(
                    "商品新增",
                    new String(
                            brokerController.readStoredMessage(receipt).getBody(),
                            StandardCharsets.UTF_8));
        }
    }

    /**
     * 没有消费组时仍可发送、读取和恢复正文，不为保存消息伪造默认组。
     */
    @Test
    public void testProducerOnlyBrokerCanStoreAndRestoreMessages() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articlesTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLES_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder()
                        .topicName(PRODUCTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);

        Path directory = temporary.newFolder().toPath();
        SendReceipt receipt;
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of();
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            // 1. 生产者只需 Topic 存在，不要求任何消费者已经上线或登记。
            assertTrue(
                    clientManager.getTopicRouteData(ARTICLES_TOPIC).getConsumerGroups().isEmpty());
            receipt =
                    clientManagerProducer.send(
                            new Message(
                                    ARTICLES_TOPIC, "等待将来的处理".getBytes(StandardCharsets.UTF_8)));
            assertEquals(
                    "等待将来的处理",
                    new String(
                            brokerController.readStoredMessage(receipt).getBody(),
                            StandardCharsets.UTF_8));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            brokerController
                                    .getPopMessageProcessor()
                                    .receiveMessage("unknown", receipt.getMessageQueue(), 1, 1024));
        }

        // 2. 磁盘恢复也不依赖组；本例固定订阅，不在重启时悄悄新增组补消费历史。
        DefaultMessageStore reopenedMessageStore = new DefaultMessageStore(directory);
        List<SubscriptionGroupConfig> emptyConsumerGroupConfigList = List.of();
        BrokerConfig reopenedBrokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(reopenedMessageStore)
                        .topics(topicConfigList)
                        .consumerGroups(emptyConsumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController1 = new BrokerController(reopenedBrokerConfig)) {
            assertEquals(1, brokerController1.getStoredMessageCount());
            assertEquals(
                    "等待将来的处理",
                    new String(
                            brokerController1.readStoredMessage(receipt).getBody(),
                            StandardCharsets.UTF_8));
        }
    }

    // ==================== 同组竞争与独立组进度 ====================

    /**
     * 两个客户端竞争同组同一条消息，只有一个领取成功；另一组仍独立领取。
     */
    @Test
    public void testConcurrentConsumersShareOnlyTheirOwnGroupProgress() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articlesTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLES_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder()
                        .topicName(PRODUCTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .topic(PRODUCTS_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .build();
        SubscriptionGroupConfig inventoryConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(INVENTORY_CONSUMER_GROUP)
                        .topic(PRODUCTS_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(
                        searchConsumerGroupConfig,
                        auditConsumerGroupConfig,
                        inventoryConsumerGroupConfig);

        ExecutorService receiverExecutor = Executors.newFixedThreadPool(2);
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager clientManager1 =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
             ClientManager clientManager2 =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer clientManager1Producer = new ProducerImpl(clientManager1);
            // 1. 两个线程都准备好后同时发起 RPC，不依赖哪个线程先得到 CPU。
            SendReceipt receipt =
                    clientManager1Producer.send(
                            new Message(ARTICLES_TOPIC, "文章修改".getBytes(StandardCharsets.UTF_8)));
            CountDownLatch readyLatch = new CountDownLatch(2);
            CountDownLatch startLatch = new CountDownLatch(1);
            Future<List<MessageView>> receiveFuture1 =
                    receiverExecutor.submit(
                            () -> {
                                readyLatch.countDown();
                                assertTrue(startLatch.await(10, TimeUnit.SECONDS));
                                return clientManager1.receive(
                                        SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024);
                            });
            Future<List<MessageView>> receiveFuture2 =
                    receiverExecutor.submit(
                            () -> {
                                readyLatch.countDown();
                                assertTrue(startLatch.await(10, TimeUnit.SECONDS));
                                return clientManager2.receive(
                                        SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024);
                            });
            assertTrue(readyLatch.await(10, TimeUnit.SECONDS));
            startLatch.countDown();
            List<MessageView> firstMessageViewList = receiveFuture1.get(10, TimeUnit.SECONDS);
            List<MessageView> secondMessageViewList = receiveFuture2.get(10, TimeUnit.SECONDS);
            assertEquals(1, firstMessageViewList.size() + secondMessageViewList.size());

            // 2. 搜索组只持有一份有效领取；审计组可以独立领取同一份正文。
            MessageView search =
                    firstMessageViewList.isEmpty()
                            ? secondMessageViewList.get(0)
                            : firstMessageViewList.get(0);
            MessageView audit =
                    clientManager2
                            .receive(AUDIT_CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024)
                            .get(0);
            assertNotEquals(search.getReceiptHandle(), audit.getReceiptHandle());
            clientManager1.acknowledge(SEARCH_CONSUMER_GROUP, search.getReceiptHandle());
            assertFalse(brokerController.isAcknowledged(AUDIT_CONSUMER_GROUP, receipt));
            clientManager2.acknowledge(AUDIT_CONSUMER_GROUP, audit.getReceiptHandle());
            assertTrue(brokerController.isAcknowledged(AUDIT_CONSUMER_GROUP, receipt));
        } finally {
            receiverExecutor.shutdownNow();
            assertTrue(receiverExecutor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    // ==================== 订阅与进度的持久化 ====================

    /**
     * 各组只保存订阅队列的进度；重启后确认状态和组间隔离仍然成立。
     */
    @Test
    public void testDiskRestartRestoresSubscriptionsAndIndependentAcknowledgments()
            throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articlesTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLES_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder()
                        .topicName(PRODUCTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .topic(PRODUCTS_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .build();
        SubscriptionGroupConfig inventoryConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(INVENTORY_CONSUMER_GROUP)
                        .topic(PRODUCTS_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(
                        searchConsumerGroupConfig,
                        auditConsumerGroupConfig,
                        inventoryConsumerGroupConfig);

        Path directory = temporary.newFolder().toPath();
        SendReceipt article;
        SendReceipt product;
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            // 1. 两个 Topic 都有 Queue 0；搜索组处理文章，审计组尚未处理。
            article =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            ARTICLES_TOPIC,
                                            "文章修改".getBytes(StandardCharsets.UTF_8)));
            product =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(
                                    new Message(
                                            PRODUCTS_TOPIC,
                                            "商品调价".getBytes(StandardCharsets.UTF_8)));
            MessageView messageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(
                                    SEARCH_CONSUMER_GROUP, article.getMessageQueue(), 1, 1024)
                            .get(0);
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
        }

        // 2. 恢复后的状态数量按该组订阅的队列计算，不按整个 Broker 的消息总数计算。
        DefaultMessageStore reopenedMessageStore = new DefaultMessageStore(directory);
        BrokerConfig reopenedBrokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(reopenedMessageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController1 = new BrokerController(reopenedBrokerConfig)) {
            assertTrue(brokerController1.isAcknowledged(SEARCH_CONSUMER_GROUP, article));
            assertFalse(brokerController1.isAcknowledged(AUDIT_CONSUMER_GROUP, article));
            assertFalse(brokerController1.isAcknowledged(INVENTORY_CONSUMER_GROUP, product));
            assertEquals(1, brokerController1.getUnacknowledgedMessageCount(SEARCH_CONSUMER_GROUP));
            assertEquals(1, brokerController1.getUnacknowledgedMessageCount(AUDIT_CONSUMER_GROUP));
            assertEquals(
                    1, brokerController1.getUnacknowledgedMessageCount(INVENTORY_CONSUMER_GROUP));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            brokerController1
                                    .getPopMessageProcessor()
                                    .receiveMessage(
                                            AUDIT_CONSUMER_GROUP,
                                            product.getMessageQueue(),
                                            1,
                                            1024));
        }
    }

    /**
     * 订阅是集合，源码中交换 Topic 声明顺序不应改变含义。
     */
    @Test
    public void testRestartAcceptsReorderedSubscriptions() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articlesTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLES_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder()
                        .topicName(PRODUCTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);

        Path directory = temporary.newFolder().toPath();
        DefaultMessageStore messageStore = new DefaultMessageStore(directory);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .topic(PRODUCTS_TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(searchConsumerGroupConfig);
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            brokerController
                    .getSendMessageProcessor()
                    .sendMessage(
                            new Message(ARTICLES_TOPIC, "文章内容".getBytes(StandardCharsets.UTF_8)));
        }
        DefaultMessageStore reopenedMessageStore = new DefaultMessageStore(directory);
        SubscriptionGroupConfig reorderedSearchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(PRODUCTS_TOPIC)
                        .topic(ARTICLES_TOPIC)
                        .build();
        List<SubscriptionGroupConfig> reorderedConsumerGroupConfigList =
                List.of(reorderedSearchConsumerGroupConfig);
        BrokerConfig reorderedBrokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(reopenedMessageStore)
                        .topics(topicConfigList)
                        .consumerGroups(reorderedConsumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController1 = new BrokerController(reorderedBrokerConfig)) {
            assertEquals(1, brokerController1.getUnacknowledgedMessageCount(SEARCH_CONSUMER_GROUP));
        }
    }

    // ==================== 订阅、心跳与恢复校验 ====================

    /**
     * 不明确订阅、订阅未知 Topic 或重复定义组，都在打开存储前拒绝。
     */
    @Test
    public void testInvalidSubscriptionDefinitionsAreRejected() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articlesTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLES_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder()
                        .topicName(PRODUCTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);

        // 1. 名称、非空订阅集合和已定义 Topic 都是建立消费状态的前提。
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    DefaultMessageStore messageStore =
                            new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
                    SubscriptionGroupConfig ConsumerGroupConfig =
                            SubscriptionGroupConfig.builder()
                                    .groupName(" ")
                                    .topic(ARTICLES_TOPIC)
                                    .build();
                    List<SubscriptionGroupConfig> consumerGroupConfigList =
                            List.of(ConsumerGroupConfig);
                    BrokerConfig brokerConfig =
                            BrokerConfig.builder()
                                    .brokerName(BROKER_NAME)
                                    .messageStore(messageStore)
                                    .topics(topicConfigList)
                                    .consumerGroups(consumerGroupConfigList)
                                    .maxAttempts(MAX_ATTEMPTS)
                                    .build();
                    new BrokerController(brokerConfig);
                });
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    DefaultMessageStore messageStore =
                            new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
                    SubscriptionGroupConfig searchConsumerGroupConfig =
                            SubscriptionGroupConfig.builder()
                                    .groupName(SEARCH_CONSUMER_GROUP)
                                    .build();
                    List<SubscriptionGroupConfig> consumerGroupConfigList =
                            List.of(searchConsumerGroupConfig);
                    BrokerConfig brokerConfig =
                            BrokerConfig.builder()
                                    .brokerName(BROKER_NAME)
                                    .messageStore(messageStore)
                                    .topics(topicConfigList)
                                    .consumerGroups(consumerGroupConfigList)
                                    .maxAttempts(MAX_ATTEMPTS)
                                    .build();
                    new BrokerController(brokerConfig);
                });
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    DefaultMessageStore messageStore =
                            new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
                    SubscriptionGroupConfig searchConsumerGroupConfig =
                            SubscriptionGroupConfig.builder()
                                    .groupName(SEARCH_CONSUMER_GROUP)
                                    .topic("missing")
                                    .build();
                    List<SubscriptionGroupConfig> consumerGroupConfigList =
                            List.of(searchConsumerGroupConfig);
                    BrokerConfig brokerConfig =
                            BrokerConfig.builder()
                                    .brokerName(BROKER_NAME)
                                    .messageStore(messageStore)
                                    .topics(topicConfigList)
                                    .consumerGroups(consumerGroupConfigList)
                                    .maxAttempts(MAX_ATTEMPTS)
                                    .build();
                    new BrokerController(brokerConfig);
                });

        // 2. 同名组不能后定义覆盖前定义；要在一个组定义中列出两个 Topic。
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .build();
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    DefaultMessageStore messageStore =
                            new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
                    List<SubscriptionGroupConfig> consumerGroupConfigList =
                            List.of(subscriptionGroupConfig, subscriptionGroupConfig);
                    BrokerConfig brokerConfig =
                            BrokerConfig.builder()
                                    .brokerName(BROKER_NAME)
                                    .messageStore(messageStore)
                                    .topics(topicConfigList)
                                    .consumerGroups(consumerGroupConfigList)
                                    .maxAttempts(MAX_ATTEMPTS)
                                    .build();
                    new BrokerController(brokerConfig);
                });
    }

    /**
     * 配置响应只返回当前 Topic 的订阅组；网络请求仍在服务端重新校验。
     */
    @Test
    public void testGrpcRejectsUnsubscribedReceiveHeartbeatAndForeignGroupAck() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articlesTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLES_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder()
                        .topicName(PRODUCTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .topic(PRODUCTS_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .build();
        SubscriptionGroupConfig inventoryConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(INVENTORY_CONSUMER_GROUP)
                        .topic(PRODUCTS_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(
                        searchConsumerGroupConfig,
                        auditConsumerGroupConfig,
                        inventoryConsumerGroupConfig);

        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            // 1. 同一服务端按 Topic 返回不同组集合，SDK 不能把它解释为 Broker 全局组列表。
            assertEquals(
                    Set.of(SEARCH_CONSUMER_GROUP, AUDIT_CONSUMER_GROUP),
                    clientManager.getTopicRouteData(ARTICLES_TOPIC).getConsumerGroups());
            assertEquals(
                    Set.of(SEARCH_CONSUMER_GROUP, INVENTORY_CONSUMER_GROUP),
                    clientManager.getTopicRouteData(PRODUCTS_TOPIC).getConsumerGroups());
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            new PushConsumerImpl(
                                    clientManager,
                                    PRODUCTS_TOPIC,
                                    AUDIT_CONSUMER_GROUP,
                                    message -> ConsumeResult.SUCCESS,
                                    1,
                                    1));
            SendReceipt receipt =
                    clientManagerProducer.send(
                            new Message(PRODUCTS_TOPIC, "商品调价".getBytes(StandardCharsets.UTF_8)));

            // 2. 绕过 PushConsumer 的构造校验，直接发 RPC；Broker 仍拒绝未订阅组。
            BadRequestException receiveBadRequestException =
                    assertThrows(
                            BadRequestException.class,
                            () ->
                                    clientManager.receive(
                                            AUDIT_CONSUMER_GROUP,
                                            receipt.getMessageQueue(),
                                            1,
                                            1024));
            assertEquals(Code.BAD_REQUEST_VALUE, receiveBadRequestException.getResponseCode());
            BadRequestException heartbeatBadRequestException =
                    assertThrows(
                            BadRequestException.class,
                            () ->
                                    clientManager.registerConsumer(
                                            PRODUCTS_TOPIC, AUDIT_CONSUMER_GROUP, "audit-client"));
            assertEquals(Code.BAD_REQUEST_VALUE, heartbeatBadRequestException.getResponseCode());
            assertEquals(0, brokerController.getRegisteredConsumerCount(AUDIT_CONSUMER_GROUP));

            // 3. 搜索组的合法领取凭据，也不能让未订阅组或另一个订阅组代为确认。
            MessageView messageView =
                    clientManager
                            .receive(SEARCH_CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024)
                            .get(0);
            assertThrows(
                    BadRequestException.class,
                    () ->
                            clientManager.acknowledge(
                                    AUDIT_CONSUMER_GROUP, messageView.getReceiptHandle()));
            assertThrows(
                    BadRequestException.class,
                    () ->
                            clientManager.acknowledge(
                                    INVENTORY_CONSUMER_GROUP, messageView.getReceiptHandle()));
            clientManager.acknowledge(SEARCH_CONSUMER_GROUP, messageView.getReceiptHandle());
            assertTrue(brokerController.isAcknowledged(SEARCH_CONSUMER_GROUP, receipt));
            assertFalse(brokerController.isAcknowledged(INVENTORY_CONSUMER_GROUP, receipt));
        }
    }

    /**
     * 心跳不能替客户端创建订阅，也不能用同一个实例编号悄悄切换 Topic。
     */
    @Test
    public void testHeartbeatPreservesConsumerGroupAndTopicIdentity() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig articlesTopicConfig =
                TopicConfig.builder()
                        .topicName(ARTICLES_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig productsTopicConfig =
                TopicConfig.builder()
                        .topicName(PRODUCTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(SEARCH_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .topic(PRODUCTS_TOPIC)
                        .build();
        SubscriptionGroupConfig auditConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(AUDIT_CONSUMER_GROUP)
                        .topic(ARTICLES_TOPIC)
                        .build();
        SubscriptionGroupConfig inventoryConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(INVENTORY_CONSUMER_GROUP)
                        .topic(PRODUCTS_TOPIC)
                        .build();

        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(
                        searchConsumerGroupConfig,
                        auditConsumerGroupConfig,
                        inventoryConsumerGroupConfig);

        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(MAX_ATTEMPTS)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            // 1. 搜索组的两个客户端各自选择一个 Topic，组本身仍订阅两个 Topic。
            brokerController
                    .getClientManageProcessor()
                    .heartBeat(SEARCH_CONSUMER_GROUP, ARTICLES_TOPIC, "article-client");
            brokerController
                    .getClientManageProcessor()
                    .heartBeat(SEARCH_CONSUMER_GROUP, PRODUCTS_TOPIC, "product-client");
            try {
                assertEquals(2, brokerController.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));
                brokerController
                        .getClientManageProcessor()
                        .heartBeat(SEARCH_CONSUMER_GROUP, ARTICLES_TOPIC, "article-client");
                assertEquals(2, brokerController.getRegisteredConsumerCount(SEARCH_CONSUMER_GROUP));

                // 2. 重复心跳是续租；改变实例的组或 Topic 是配置错误。
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                brokerController
                                        .getClientManageProcessor()
                                        .heartBeat(
                                                SEARCH_CONSUMER_GROUP,
                                                PRODUCTS_TOPIC,
                                                "article-client"));
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                brokerController
                                        .getClientManageProcessor()
                                        .heartBeat(
                                                AUDIT_CONSUMER_GROUP,
                                                ARTICLES_TOPIC,
                                                "article-client"));
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                brokerController
                                        .getClientManageProcessor()
                                        .heartBeat(
                                                AUDIT_CONSUMER_GROUP,
                                                PRODUCTS_TOPIC,
                                                "wrong-client"));
            } finally {
                brokerController.getClientManageProcessor().unregisterClient("article-client");
                brokerController.getClientManageProcessor().unregisterClient("product-client");
            }
        }
    }

    /**
     * 恢复时分别校验订阅定义与保存格式；各组独立准备文件，并保留失败后的原始数据。
     */
    @Test
    public void testRestartRejectsIncompatibleSubscriptionsAndFormats() throws Exception {
        // 1. 空队列也必须核对订阅关系，不能仅从消费记录推断。
        {
            // 配置输入：先列出本例使用的主题与消费组订阅。
            TopicConfig articlesTopicConfig =
                    TopicConfig.builder()
                            .topicName(ARTICLES_TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();
            TopicConfig productsTopicConfig =
                    TopicConfig.builder()
                            .topicName(PRODUCTS_TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();

            List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);

            Path directory = temporary.newFolder().toPath();
            DefaultMessageStore messageStore = new DefaultMessageStore(directory);
            SubscriptionGroupConfig searchConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(SEARCH_CONSUMER_GROUP)
                            .topic(ARTICLES_TOPIC)
                            .build();
            List<SubscriptionGroupConfig> consumerGroupConfigList =
                    List.of(searchConsumerGroupConfig);
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(messageStore)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .maxAttempts(MAX_ATTEMPTS)
                            .build();

            try (BrokerController brokerController = new BrokerController(brokerConfig)) {
                assertEquals(0, brokerController.getStoredMessageCount());
            }
            Path file = directory.resolve("checkpoint.json");
            String original = Files.readString(file);

            // 1.1. 组名相同但订阅不同，也必须拒绝恢复，不能把空消费记录当成无订阅约束。
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        DefaultMessageStore reopenedMessageStore =
                                new DefaultMessageStore(directory);
                        SubscriptionGroupConfig changedSearchConsumerGroupConfig =
                                SubscriptionGroupConfig.builder()
                                        .groupName(SEARCH_CONSUMER_GROUP)
                                        .topic(PRODUCTS_TOPIC)
                                        .build();
                        List<SubscriptionGroupConfig> changedConsumerGroupConfigList =
                                List.of(changedSearchConsumerGroupConfig);
                        BrokerConfig changedBrokerConfig =
                                BrokerConfig.builder()
                                        .brokerName(BROKER_NAME)
                                        .messageStore(reopenedMessageStore)
                                        .topics(topicConfigList)
                                        .consumerGroups(changedConsumerGroupConfigList)
                                        .maxAttempts(MAX_ATTEMPTS)
                                        .build();
                        new BrokerController(changedBrokerConfig);
                    });
            assertEquals(original, Files.readString(file));

            // 1.2. 失败后释放文件锁，原配置仍可重新打开。
            DefaultMessageStore reopenedMessageStore = new DefaultMessageStore(directory);

            List<SubscriptionGroupConfig> changedConsumerGroupConfigList =
                    List.of(searchConsumerGroupConfig);
            BrokerConfig changedBrokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(reopenedMessageStore)
                            .topics(topicConfigList)
                            .consumerGroups(changedConsumerGroupConfigList)
                            .maxAttempts(MAX_ATTEMPTS)
                            .build();

            try (BrokerController brokerController1 = new BrokerController(changedBrokerConfig)) {
                assertEquals(
                        Set.of(SEARCH_CONSUMER_GROUP),
                        brokerController1.getConsumerGroups(ARTICLES_TOPIC));
            }
        }

        // 2. 缺少显式订阅定义的旧格式被拒绝，原文件内容保持不变。
        {
            // 配置输入：先列出本例使用的主题与消费组订阅。
            TopicConfig articlesTopicConfig =
                    TopicConfig.builder()
                            .topicName(ARTICLES_TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();
            TopicConfig productsTopicConfig =
                    TopicConfig.builder()
                            .topicName(PRODUCTS_TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();

            List<TopicConfig> topicConfigList = List.of(articlesTopicConfig, productsTopicConfig);
            SubscriptionGroupConfig searchConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(SEARCH_CONSUMER_GROUP)
                            .topic(ARTICLES_TOPIC)
                            .topic(PRODUCTS_TOPIC)
                            .build();
            SubscriptionGroupConfig auditConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(AUDIT_CONSUMER_GROUP)
                            .topic(ARTICLES_TOPIC)
                            .build();
            SubscriptionGroupConfig inventoryConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(INVENTORY_CONSUMER_GROUP)
                            .topic(PRODUCTS_TOPIC)
                            .build();

            List<SubscriptionGroupConfig> consumerGroupConfigList =
                    List.of(
                            searchConsumerGroupConfig,
                            auditConsumerGroupConfig,
                            inventoryConsumerGroupConfig);

            Path directory = temporary.newFolder().toPath();
            DefaultMessageStore messageStore = new DefaultMessageStore(directory);
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .brokerName(BROKER_NAME)
                            .messageStore(messageStore)
                            .topics(topicConfigList)
                            .consumerGroups(consumerGroupConfigList)
                            .maxAttempts(MAX_ATTEMPTS)
                            .build();

            try (BrokerController brokerController2 = new BrokerController(brokerConfig)) {
                brokerController2
                        .getSendMessageProcessor()
                        .sendMessage(
                                new Message(
                                        ARTICLES_TOPIC, "保留原文".getBytes(StandardCharsets.UTF_8)));
            }
            Path file = directory.resolve("checkpoint.json");
            String oldFormat =
                    Files.readString(file)
                            .replace(
                                    "\"formatVersion\": " + BrokerState.FORMAT_VERSION,
                                    "\"formatVersion\": 3");
            Files.writeString(file, oldFormat);
            assertThrows(
                    IllegalStateException.class,
                    () -> {
                        DefaultMessageStore reopenedMessageStore =
                                new DefaultMessageStore(directory);
                        BrokerConfig reopenedBrokerConfig =
                                BrokerConfig.builder()
                                        .brokerName(BROKER_NAME)
                                        .messageStore(reopenedMessageStore)
                                        .topics(topicConfigList)
                                        .consumerGroups(consumerGroupConfigList)
                                        .maxAttempts(MAX_ATTEMPTS)
                                        .build();
                        new BrokerController(reopenedBrokerConfig);
                    });
            assertEquals(oldFormat, Files.readString(file));
        }
    }
}
