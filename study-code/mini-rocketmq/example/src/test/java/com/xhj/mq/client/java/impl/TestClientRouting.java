package com.xhj.mq.client.java.impl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.broker.processor.SendMessageProcessor;
import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.exception.NotFoundException;
import com.xhj.mq.client.java.exception.ProxyTimeoutException;
import com.xhj.mq.client.java.impl.consumer.PushConsumerImpl;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.client.java.route.TopicRouteManager;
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
import com.xhj.mq.model.route.TopicRouteData;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.GetConfigRequest;
import com.xhj.mq.protocol.GetConfigResponse;
import com.xhj.mq.protocol.SendMessageRequest;
import com.xhj.mq.protocol.SendMessageResponse;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.StoreTestUtils;

import io.grpc.Attributes;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerTransportFilter;
import io.grpc.Status;
import io.grpc.netty.NettyServerBuilder;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * TestClientRouting
 *
 * @author XJks
 * @description 先验证一个地址复用一个通信客户端，再验证多 Topic 路由、独立消费者与路由失败。
 * <p>完整调用链：{@link Producer#send(Message)} → {@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send(Message)}
 * → {@link com.xhj.mq.client.java.route.TopicRouteManager#getTopicRouteData(String)}
 * → {@link RpcClientImpl#sendMessage} → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)}。
 * 领取与确认沿 {@link ClientManager#receive(String, MessageQueue, int, long)} 和
 * {@link ClientManager#acknowledge(String, com.xhj.mq.model.message.ReceiptHandle)} 回到队列所属节点。
 * <p>测试使用真实 TCP；服务端 TransportFilter 只观测连接数，不替代协议或 Broker 逻辑。
 */
public class TestClientRouting {
    /**
     * 每个用例独立的真实磁盘目录，由 JUnit 清理。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 只订阅延迟主题的额外消费组，不能出现在普通事件主题的路由中。
     */
    private static final String DELAY_ONLY_CONSUMER_GROUP = "delay-audit";

    /**
     * 事件消息使用的 Topic。
     */
    private static final String EVENTS_TOPIC = "events";

    /**
     * 日志消息使用的 Topic，用于与事件 Topic 区分。
     */
    private static final String LOGS_TOPIC = "logs";

    /**
     * 顺序事件使用的 Topic。
     */
    private static final String ORDERED_EVENTS_TOPIC = "ordered-events";

    /**
     * 定时事件使用的 Topic。
     */
    private static final String DELAYED_EVENTS_TOPIC = "delayed-events";

    /**
     * 本类主要消费者组的名称。
     */
    private static final String CONSUMER_GROUP = "search";

    /**
     * FIFO 消息使用的分组标识。
     */
    private static final String MESSAGE_GROUP = "group-1";

    /**
     * 第一个 Broker 的逻辑名称。
     */
    private static final String FIRST_BROKER_NAME = "broker-a";

    /**
     * 第二个 Broker 的逻辑名称。
     */
    private static final String SECOND_BROKER_NAME = "broker-b";

    /**
     * 网络和线程等待上限，不使用固定睡眠协调顺序。
     */
    private static final Duration WAIT = Duration.ofSeconds(10);

    // ==================== 连接复用与 Topic 路由 ====================

    /**
     * 一个 Channel 处理三个 Topic；路由查询、发送、领取、续期、确认都不按 Topic 新建连接。
     */
    @Test
    public void testOneEndpointChannelServesNormalFifoAndDelayTopics() throws Exception {
        AtomicInteger acceptedConnectionsAtomicInteger = new AtomicInteger();
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig orderedEventsTopicConfig =
                TopicConfig.builder()
                        .topicName(ORDERED_EVENTS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        TopicConfig delayedEventsTopicConfig =
                TopicConfig.builder()
                        .topicName(DELAYED_EVENTS_TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList =
                List.of(eventsTopicConfig, orderedEventsTopicConfig, delayedEventsTopicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .topic(ORDERED_EVENTS_TOPIC)
                        .topic(DELAYED_EVENTS_TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(FIRST_BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            InetSocketAddress listenAddress = new InetSocketAddress("127.0.0.1", 0);
            ServerTransportFilter transportFilter =
                    new ServerTransportFilter() {
                        @Override
                        public Attributes transportReady(Attributes attributes) {
                            acceptedConnectionsAtomicInteger.incrementAndGet();
                            return attributes;
                        }
                    };
            GrpcMessagingApplication grpcMessagingApplication =
                    GrpcMessagingApplication.create(brokerController);

            io.grpc.Server unstartedServer =
                    NettyServerBuilder.forAddress(listenAddress)
                            .addTransportFilter(transportFilter)
                            .addService(grpcMessagingApplication)
                            .build();

            Server server = unstartedServer.start();
            try (ClientManager clientManager =
                         BrokerGrpcUtils.createClientManager(
                                 WAIT, new InetSocketAddress("127.0.0.1", server.getPort()))) {
                // 1. 三个 Topic 各有独立路由；重复查询读取同一个缓存快照。
                TopicRouteData events = clientManager.getTopicRouteData(EVENTS_TOPIC);
                assertSame(events, clientManager.getTopicRouteData(EVENTS_TOPIC));
                assertEquals(MessageType.NORMAL, events.getMessageType());
                assertEquals(
                        MessageType.FIFO,
                        clientManager.getTopicRouteData(ORDERED_EVENTS_TOPIC).getMessageType());
                assertEquals(
                        MessageType.DELAY,
                        clientManager.getTopicRouteData(DELAYED_EVENTS_TOPIC).getMessageType());
                assertEquals(1, acceptedConnectionsAtomicInteger.get());

                // 2. 一个生产者通过同一管理器向三个 Topic 发送，不切换通信对象。
                Producer producer = new ProducerImpl(clientManager);
                SendReceipt normalSendReceipt =
                        producer.send(
                                new Message(
                                        EVENTS_TOPIC, "normal".getBytes(StandardCharsets.UTF_8)));
                SendReceipt fifo =
                        producer.send(
                                new Message(
                                        ORDERED_EVENTS_TOPIC,
                                        "ordered".getBytes(StandardCharsets.UTF_8),
                                        MESSAGE_GROUP));
                producer.send(
                        Message.scheduled(
                                DELAYED_EVENTS_TOPIC,
                                "later".getBytes(StandardCharsets.UTF_8),
                                Instant.now().plusSeconds(60)));
                assertNotEquals(normalSendReceipt.getMessageQueue(), fifo.getMessageQueue());

                // 3. 先领取普通消息，再操作 FIFO Topic，仍能对普通消息续期并确认。
                MessageView messageView =
                        clientManager
                                .receive(
                                        CONSUMER_GROUP,
                                        normalSendReceipt.getMessageQueue(),
                                        1,
                                        1024)
                                .get(0);
                MessageView ordered =
                        clientManager
                                .receive(CONSUMER_GROUP, fifo.getMessageQueue(), 1, 1024)
                                .get(0);
                clientManager.acknowledge(
                        CONSUMER_GROUP,
                        clientManager.changeInvisibleDuration(
                                CONSUMER_GROUP,
                                messageView.getReceiptHandle(),
                                Duration.ofSeconds(30).toNanos()));
                clientManager.acknowledge(CONSUMER_GROUP, ordered.getReceiptHandle());
                assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, normalSendReceipt));
                assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, fifo));
                assertEquals(1, acceptedConnectionsAtomicInteger.get());
            } finally {
                server.shutdownNow();
                assertTrue(server.awaitTermination(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            }
        }
    }

    /**
     * 不同 Topic 汇总各自的 Broker、队列和订阅组；穿插其他 Topic 的发送不改变普通主题的轮询。
     * <p>两个 Broker 都承载 events，FIFO 只在第一个节点，延迟主题只在第二个节点。
     * 额外的 delay-audit 组只订阅延迟主题，events 的路由必须排除它。
     */
    @Test
    public void testTopicRoutesIsolateBrokersGroupsAndRoundRobin() throws Exception {
        // 1. 明确节点与订阅关系，避免只靠同号 Queue 0 判断队列归属。
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig orderedEventsTopicConfig =
                TopicConfig.builder()
                        .topicName(ORDERED_EVENTS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(eventsTopicConfig, orderedEventsTopicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .topic(ORDERED_EVENTS_TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);

        BrokerConfig brokerConfig1 =
                BrokerConfig.builder()
                        .brokerName(FIRST_BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        TopicConfig delayedEventsTopicConfig =
                TopicConfig.builder()
                        .topicName(DELAYED_EVENTS_TOPIC)
                        .messageType(MessageType.DELAY)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig secondBrokerConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .topic(DELAYED_EVENTS_TOPIC)
                        .build();
        SubscriptionGroupConfig delayOnlyConsumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(DELAY_ONLY_CONSUMER_GROUP)
                        .topic(DELAYED_EVENTS_TOPIC)
                        .build();

        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig2 =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .brokerName(SECOND_BROKER_NAME)
                        .topic(eventsTopicConfig)
                        .topic(delayedEventsTopicConfig)
                        .consumerGroup(secondBrokerConsumerGroupConfig)
                        .consumerGroup(delayOnlyConsumerGroupConfig)
                        .build();
        try (BrokerController brokerController1 = new BrokerController(brokerConfig1);
             BrokerController brokerController2 = new BrokerController(brokerConfig2);
             GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
             GrpcServer grpcServer2 = new GrpcServer(brokerController2, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT,
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()))) {
            // 2. events 汇总两个节点，但不能混入其他主题的队列或订阅组。
            TopicRouteData eventsRoute = clientManager.getTopicRouteData(EVENTS_TOPIC);
            assertEquals(2, eventsRoute.getMessageQueues().size());
            assertTrue(
                    eventsRoute.getMessageQueues().stream()
                            .allMatch(queue -> queue.getTopic().equals(EVENTS_TOPIC)));
            assertEquals(1, eventsRoute.getConsumerGroups().size());
            assertTrue(eventsRoute.getConsumerGroups().contains(CONSUMER_GROUP));
            assertFalse(eventsRoute.getConsumerGroups().contains(DELAY_ONLY_CONSUMER_GROUP));
            assertEquals(
                    List.of(FIRST_BROKER_NAME),
                    clientManager
                            .getTopicRouteData(ORDERED_EVENTS_TOPIC)
                            .getMessageQueues()
                            .stream()
                            .map(MessageQueue::getBrokerName)
                            .toList());
            assertEquals(
                    List.of(SECOND_BROKER_NAME),
                    clientManager
                            .getTopicRouteData(DELAYED_EVENTS_TOPIC)
                            .getMessageQueues()
                            .stream()
                            .map(MessageQueue::getBrokerName)
                            .toList());

            // 3. 普通消息之间穿插 FIFO 和延迟消息，普通主题仍依次发往 a、b、a。
            Producer producer = new ProducerImpl(clientManager);
            SendReceipt firstEvent =
                    producer.send(
                            new Message(EVENTS_TOPIC, "event-1".getBytes(StandardCharsets.UTF_8)));
            SendReceipt ordered =
                    producer.send(
                            new Message(
                                    ORDERED_EVENTS_TOPIC,
                                    "ordered".getBytes(StandardCharsets.UTF_8),
                                    MESSAGE_GROUP));
            SendReceipt secondEvent =
                    producer.send(
                            new Message(EVENTS_TOPIC, "event-2".getBytes(StandardCharsets.UTF_8)));
            SendReceipt delayed =
                    producer.send(
                            Message.scheduled(
                                    DELAYED_EVENTS_TOPIC,
                                    "later".getBytes(StandardCharsets.UTF_8),
                                    Instant.now().plusSeconds(60)));
            SendReceipt thirdEvent =
                    producer.send(
                            new Message(EVENTS_TOPIC, "event-3".getBytes(StandardCharsets.UTF_8)));
            assertEquals(FIRST_BROKER_NAME, firstEvent.getMessageQueue().getBrokerName());
            assertEquals(SECOND_BROKER_NAME, secondEvent.getMessageQueue().getBrokerName());
            assertEquals(FIRST_BROKER_NAME, thirdEvent.getMessageQueue().getBrokerName());

            // 4. 两节点都有 Queue 0，先确认第二个节点的消息，不能误确认第一个节点的记录。
            MessageView secondView =
                    clientManager
                            .receive(CONSUMER_GROUP, secondEvent.getMessageQueue(), 1, 1024)
                            .get(0);
            assertEquals(secondEvent.getMessageId(), secondView.getMessageId());
            clientManager.acknowledge(CONSUMER_GROUP, secondView.getReceiptHandle());
            assertTrue(brokerController2.isAcknowledged(CONSUMER_GROUP, secondEvent));
            assertFalse(brokerController1.isAcknowledged(CONSUMER_GROUP, firstEvent));

            // 5. 第一个节点的两条普通消息按本地偏移依次领取并确认，其他 Topic 仍未完成消费。
            List<MessageView> firstMessageViewList =
                    clientManager.receive(CONSUMER_GROUP, firstEvent.getMessageQueue(), 2, 1024);
            assertEquals(2, firstMessageViewList.size());
            assertEquals(firstEvent.getMessageId(), firstMessageViewList.get(0).getMessageId());
            assertEquals(thirdEvent.getMessageId(), firstMessageViewList.get(1).getMessageId());
            for (MessageView messageView : firstMessageViewList) {
                clientManager.acknowledge(CONSUMER_GROUP, messageView.getReceiptHandle());
            }
            assertTrue(brokerController1.isAcknowledged(CONSUMER_GROUP, firstEvent));
            assertTrue(brokerController1.isAcknowledged(CONSUMER_GROUP, thirdEvent));
            assertFalse(brokerController1.isAcknowledged(CONSUMER_GROUP, ordered));
            assertFalse(brokerController2.isAcknowledged(CONSUMER_GROUP, delayed));
            assertTrue(
                    clientManager
                            .receive(CONSUMER_GROUP, delayed.getMessageQueue(), 1, 1024)
                            .isEmpty());
        }
    }

    // ==================== 路由并发与共享连接的生命周期 ====================

    /**
     * 并发首次查询同一个 Topic 只发布一份快照；不同 Topic 不混用配置。
     */
    @Test
    public void testConcurrentTopicQueriesShareCachedRoute() throws Exception {
        ExecutorService queryExecutor = Executors.newFixedThreadPool(3);
        CountDownLatch readyLatch = new CountDownLatch(3);
        CountDownLatch startLatch = new CountDownLatch(1);
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig orderedEventsTopicConfig =
                TopicConfig.builder()
                        .topicName(ORDERED_EVENTS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(eventsTopicConfig, orderedEventsTopicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .topic(ORDERED_EVENTS_TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(FIRST_BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            // 1. 三个线程在同一屏障后首次请求路由，不依赖线程碰巧按顺序执行。
            Callable<TopicRouteData> queryCallable =
                    () -> {
                        readyLatch.countDown();
                        assertTrue(startLatch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS));
                        return clientManager.getTopicRouteData(EVENTS_TOPIC);
                    };
            Future<TopicRouteData> routeFuture1 = queryExecutor.submit(queryCallable);
            Future<TopicRouteData> routeFuture2 = queryExecutor.submit(queryCallable);
            Future<TopicRouteData> routeFuture3 = queryExecutor.submit(queryCallable);
            assertTrue(readyLatch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            startLatch.countDown();

            // 2. 三者拿到同一份缓存；随后查询另一 Topic 不会改写原快照。
            TopicRouteData topicRouteData =
                    routeFuture1.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            assertSame(topicRouteData, routeFuture2.get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            assertSame(topicRouteData, routeFuture3.get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            assertEquals(
                    MessageType.FIFO,
                    clientManager.getTopicRouteData(ORDERED_EVENTS_TOPIC).getMessageType());
            assertEquals(MessageType.NORMAL, topicRouteData.getMessageType());
        } finally {
            startLatch.countDown();
            queryExecutor.shutdownNow();
            assertTrue(queryExecutor.awaitTermination(WAIT.toMillis(), TimeUnit.MILLISECONDS));
        }
    }

    /**
     * 两个消费者共享通信管理器，但唤醒和生命周期各自独立。
     */
    @Test
    public void testClosingOneTopicConsumerDoesNotStopAnotherTopicConsumer() throws Exception {
        CountDownLatch eventsHandledLatch = new CountDownLatch(1);
        CountDownLatch logsHandledLatch = new CountDownLatch(2);
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        TopicConfig logsTopicConfig =
                TopicConfig.builder()
                        .topicName(LOGS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(eventsTopicConfig, logsTopicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .topic(LOGS_TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(FIRST_BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager clientManager =
                     BrokerGrpcUtils.createClientManager(
                             WAIT, new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
             PushConsumer events =
                     new PushConsumerImpl(
                             clientManager,
                             EVENTS_TOPIC,
                             CONSUMER_GROUP,
                             view -> {
                                 eventsHandledLatch.countDown();
                                 return ConsumeResult.SUCCESS;
                             },
                             1,
                             1);
             PushConsumer logs =
                     new PushConsumerImpl(
                             clientManager,
                             LOGS_TOPIC,
                             CONSUMER_GROUP,
                             view -> {
                                 logsHandledLatch.countDown();
                                 return ConsumeResult.SUCCESS;
                             },
                             1,
                             1)) {
            // 1. 两个消费者订阅不同 Topic，使用同一管理器和同一地址的 Channel。
            events.start();
            logs.start();
            Producer producer = new ProducerImpl(clientManager);
            SendReceipt event =
                    producer.send(
                            new Message(EVENTS_TOPIC, "event-1".getBytes(StandardCharsets.UTF_8)));
            producer.send(new Message(LOGS_TOPIC, "log-1".getBytes(StandardCharsets.UTF_8)));
            assertTrue(eventsHandledLatch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, event, WAIT));

            // 2. 关闭 events 消费者，不关闭共享管理器；logs 仍能接收并确认新消息。
            events.close();
            SendReceipt log =
                    producer.send(
                            new Message(LOGS_TOPIC, "log-2".getBytes(StandardCharsets.UTF_8)));
            assertTrue(logsHandledLatch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, log, WAIT));
            assertEquals(1, brokerController.getRegisteredConsumerCount(CONSUMER_GROUP));
        }
    }

    // ==================== 地址与查询失败 ====================

    /**
     * 同一地址不能重复登记；管理器构造失败时资源仍由调用方关闭。
     */
    @Test
    public void testDuplicateEndpointIsRejectedWithoutTakingOwnership() throws Exception {
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        List<TopicConfig> topicConfigList = List.of(eventsTopicConfig);
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        List<SubscriptionGroupConfig> consumerGroupConfigList = List.of(consumerGroupConfig);
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName(FIRST_BROKER_NAME)
                        .messageStore(messageStore)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
             RpcClientImpl grpcBrokerClient1 =
                     new RpcClientImpl("127.0.0.1", grpcServer.getPort(), WAIT);
             RpcClientImpl duplicate =
                     new RpcClientImpl("127.0.0.1", grpcServer.getPort(), WAIT)) {
            // 1. 地址相同而对象不同，不能放进同一个 endpoint2RpcClient。
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new ClientManagerImpl(List.of(grpcBrokerClient1, duplicate)));

            // 2. 构造失败不能替调用方关闭客户端，两个对象仍可发起查询。
            assertEquals(
                    EVENTS_TOPIC,
                    ClientImpl.handleClientFuture(
                                    grpcBrokerClient1.getConfig(
                                            GetConfigRequest.newBuilder()
                                                    .setTopic(EVENTS_TOPIC)
                                                    .build()))
                            .getTopic());
            assertEquals(
                    EVENTS_TOPIC,
                    ClientImpl.handleClientFuture(
                                    duplicate.getConfig(
                                            GetConfigRequest.newBuilder()
                                                    .setTopic(EVENTS_TOPIC)
                                                    .build()))
                            .getTopic());
        }
    }

    /**
     * 查路由失败不能污染缓存；只有查配置的 NOT_FOUND 表示节点没有这个 Topic。
     */
    @Test
    public void testFailedRouteQueryIsNotCachedAsMissingTopic() throws Exception {
        AtomicBoolean rejectQueryAtomicBoolean = new AtomicBoolean(true);
        AtomicInteger queryCountAtomicInteger = new AtomicInteger();
        TopicConfig topicConfig = TopicConfig.builder().topicName(EVENTS_TOPIC).build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore2 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig healthyBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore2)
                        .brokerName(SECOND_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .build();
        DefaultMessageStore messageStore3 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore3)
                        .brokerName(FIRST_BROKER_NAME)
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .build();

        // 一个节点始终正常；另一个节点可临时拒绝配置查询，且发送接口返回 NOT_FOUND 供对照。
        try (BrokerController healthyBroker = new BrokerController(healthyBrokerConfig);
             GrpcServer healthyServer = new GrpcServer(healthyBroker, 0).start();
             BrokerController brokerController =
                     new BrokerController(brokerConfig) {

                         @Override
                         public SendMessageProcessor getSendMessageProcessor() {
                             return new SendMessageProcessor(this) {
                                 @Override
                                 public synchronized SendReceipt sendMessage(Message message) {
                                     throw Status.NOT_FOUND
                                             .withDescription("发送目标不可用")
                                             .asRuntimeException();
                                 }
                             };
                         }
                     }) {
            ServerInterceptor routeInterceptor =
                    new ServerInterceptor() {
                        @Override
                        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                                ServerCall<ReqT, RespT> call,
                                Metadata headers,
                                ServerCallHandler<ReqT, RespT> serverCallHandler) {
                            if (call.getMethodDescriptor()
                                    .getBareMethodName()
                                    .equals("GetConfig")) {
                                queryCountAtomicInteger.incrementAndGet();
                                if (rejectQueryAtomicBoolean.get()) {
                                    call.close(
                                            Status.UNAVAILABLE.withDescription("模拟配置查询暂时不可用"),
                                            new Metadata());
                                    return new ServerCall.Listener<>() {
                                    };
                                }
                            }
                            return serverCallHandler.startCall(call, headers);
                        }
                    };
            GrpcMessagingApplication grpcMessagingApplication =
                    GrpcMessagingApplication.create(brokerController);
            Server server =
                    NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                            .intercept(routeInterceptor)
                            .addService(grpcMessagingApplication)
                            .build()
                            .start();
            try (RpcClientImpl healthyClient =
                         new RpcClientImpl("127.0.0.1", healthyServer.getPort(), WAIT);
                 RpcClientImpl grpcBrokerClient =
                         new RpcClientImpl("127.0.0.1", server.getPort(), WAIT)) {
                TopicRouteManager topicRouteManager =
                        new TopicRouteManager(List.of(healthyClient, grpcBrokerClient));

                // 1. 第一个节点已返回配置；第二个节点暂时不可用，路由管理器不能缓存半份路由。
                assertThrows(
                        ProxyTimeoutException.class,
                        () -> topicRouteManager.getTopicRouteData(EVENTS_TOPIC));

                // 2. 恢复查询后，必须重新访问第二个节点并得到两个队列。
                rejectQueryAtomicBoolean.set(false);
                TopicRouteData topicRouteData = topicRouteManager.getTopicRouteData(EVENTS_TOPIC);
                assertEquals(2, topicRouteData.getMessageQueues().size());
                assertEquals(2, queryCountAtomicInteger.get());

                // 3. 查询未知 Topic 时，SDK 先识别单节点的 NOT_FOUND；所有节点都没有才拒绝整条路由。
                String missingTopic = "missing";
                NotFoundException missingTopicNotFoundException =
                        assertThrows(
                                NotFoundException.class,
                                () -> {
                                    GetConfigResponse response =
                                            ClientImpl.handleClientFuture(
                                                    grpcBrokerClient.getConfig(
                                                            GetConfigRequest.newBuilder()
                                                                    .setTopic(missingTopic)
                                                                    .build()));
                                    ClientImpl.checkResponseStatus(response.getStatus());
                                });
                assertEquals(
                        Code.TOPIC_NOT_FOUND_VALUE,
                        missingTopicNotFoundException.getResponseCode());
                assertThrows(
                        IllegalArgumentException.class,
                        () -> topicRouteManager.getTopicRouteData(missingTopic));

                // 4. 向同一个节点发送收到 NOT_FOUND，须报告 RPC 失败，不能解释成路由缺少 Topic。
                Message message = new Message(EVENTS_TOPIC, new byte[]{1});
                ClientException sendBrokerRpcException =
                        assertThrows(
                                ClientException.class,
                                () -> {
                                    SendMessageResponse response =
                                            ClientImpl.handleClientFuture(
                                                    grpcBrokerClient.sendMessage(
                                                            SendMessageRequest.newBuilder()
                                                                    .setMessage(
                                                                            com.xhj.mq.protocol
                                                                                    .converter
                                                                                    .ProtocolValueConverter
                                                                                    .toProtocolMessage(
                                                                                            message))
                                                                    .build()));
                                    ClientImpl.checkResponseStatus(response.getStatus());
                                });
                assertEquals(NotFoundException.class, sendBrokerRpcException.getClass());
                assertEquals(Code.TOPIC_NOT_FOUND_VALUE, sendBrokerRpcException.getResponseCode());
            } finally {
                server.shutdownNow();
                assertTrue(server.awaitTermination(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            }
        }
    }
}
