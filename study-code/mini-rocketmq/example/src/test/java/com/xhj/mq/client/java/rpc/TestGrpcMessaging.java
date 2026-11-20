package com.xhj.mq.client.java.rpc;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.broker.processor.ClientManageProcessor;
import com.xhj.mq.broker.processor.PopMessageProcessor;
import com.xhj.mq.broker.processor.SendMessageProcessor;
import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.exception.BadRequestException;
import com.xhj.mq.client.java.exception.InternalErrorException;
import com.xhj.mq.client.java.exception.ProxyTimeoutException;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.ClientManagerImpl;
import com.xhj.mq.client.java.impl.consumer.PushConsumerImpl;
import com.xhj.mq.client.java.impl.consumer.ReceiptHandleManager;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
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
import com.xhj.mq.model.store.DeadLetterRecord;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.StoreTestUtils;

import io.grpc.ForwardingServerCall.SimpleForwardingServerCall;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyServerBuilder;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * TestGrpcMessaging
 *
 * @author XJks
 * @description 用真实 TCP 验证消息生命周期；先读正常链路，再读顺序、失败、凭据和连接边界。
 */
public class TestGrpcMessaging {
    /**
     * 每个用例独立的真实磁盘目录，由 JUnit 清理。
     */
    @Rule public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 事件消息使用的 Topic。
     */
    private static final String EVENTS_TOPIC = "events";

    /**
     * 日志消息使用的 Topic，用于与事件 Topic 区分。
     */
    private static final String LOGS_TOPIC = "logs";

    /**
     * 本类主要消费者组的名称。
     */
    private static final String CONSUMER_GROUP = "search";

    /**
     * 所有阻塞断言均有上限，不通过 sleep 猜测线程是否执行。
     */
    private static final Duration WAIT = Duration.ofSeconds(10);

    // ==================== 真实 TCP 上的完整消费流程 ====================

    /**
     * 主测试线程编排两个生产者与两个消费者，各角色在独立线程中通过真实 TCP 协作。
     * <p>完整调用链：{@link Producer#send(Message)} → {@link RpcClientImpl#sendMessage}
     * → {@link GrpcMessagingApplication#sendMessage} → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)}；
     * {@link PushConsumer#start()} → {@link RpcClientImpl#receiveMessage}
     * → 监听器返回 SUCCESS → {@link RpcClientImpl#ackMessage}。
     * <p>Broker 使用 GrpcServer 自己的网络与请求线程，不需要一个额外线程只负责调用 start。
     * 客户端只取得地址；主测试线程直接读取 Broker 状态是实验观察，不参与消息传输。
     */
    @Test(timeout = 60_000)
    public void testTwoProducersAndTwoConsumersUseIndependentThreads() throws Exception {
        // 1. 准备一条普通队列和一个共享消费组；记录实际执行各角色的线程。
        Thread coordinatorThread = Thread.currentThread();
        Set<Thread> brokerThreadSet = ConcurrentHashMap.newKeySet();
        Set<Thread> producerThreadSet = ConcurrentHashMap.newKeySet();
        Set<Thread> consumerThreadSet = ConcurrentHashMap.newKeySet();
        Map<String, AtomicInteger> body2Count = new ConcurrentHashMap<>();
        String firstBody = "文章一";
        String secondBody = "文章二";
        Message firstMessage =
                new Message(EVENTS_TOPIC, firstBody.getBytes(StandardCharsets.UTF_8));
        Message secondMessage =
                new Message(EVENTS_TOPIC, secondBody.getBytes(StandardCharsets.UTF_8));

        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .brokerName("thread-broker")
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .capacity(100)
                        .maxMessageBytes(1024)
                        .invisibleDuration(Duration.ofSeconds(30))
                        .retryDelay(Duration.ofMillis(10))
                        .build();
        ConsumerConfig consumerConfig =
                ConsumerConfig.builder()
                        .consumeWorkerThreadCount(1)
                        .cachedMessageCountPerQueue(1)
                        .receiveBatchSize(1)
                        .build();

        // 2. 主测试线程启动服务端和四个独立客户端；Broker 请求由服务端自己的线程池执行。
        BrokerController brokerController =
                new BrokerController(brokerConfig) {

                    @Override
                    public SendMessageProcessor getSendMessageProcessor() {
                        return new SendMessageProcessor(this) {
                            @Override
                            public synchronized SendReceipt sendMessage(Message message) {
                                brokerThreadSet.add(Thread.currentThread());
                                return super.sendMessage(message);
                            }
                        };
                    }
                };
        AtomicInteger producerSequenceAtomicInteger = new AtomicInteger();
        ExecutorService publisherExecutor =
                Executors.newFixedThreadPool(
                        2,
                        action ->
                                new Thread(
                                        action,
                                        "mq-producer-"
                                                + producerSequenceAtomicInteger.incrementAndGet()));
        try (brokerController;
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager firstProducerClient =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
                ClientManager secondProducerClient =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
                ClientManager firstConsumerClient =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
                ClientManager secondConsumerClient =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            // 3. 两个生产者任务等待同一个放行信号，再分别通过各自客户端发送。
            CountDownLatch startSendingLatch = new CountDownLatch(1);
            Future<SendReceipt> sendFuture1 =
                    publisherExecutor.submit(
                            () -> {
                                producerThreadSet.add(Thread.currentThread());
                                assertTrue(
                                        "等待生产者发送信号超时",
                                        startSendingLatch.await(
                                                WAIT.toNanos(), TimeUnit.NANOSECONDS));
                                Producer producer = new ProducerImpl(firstProducerClient);
                                return producer.send(firstMessage);
                            });
            Future<SendReceipt> sendFuture2 =
                    publisherExecutor.submit(
                            () -> {
                                producerThreadSet.add(Thread.currentThread());
                                assertTrue(
                                        "等待生产者发送信号超时",
                                        startSendingLatch.await(
                                                WAIT.toNanos(), TimeUnit.NANOSECONDS));
                                Producer producer = new ProducerImpl(secondProducerClient);
                                return producer.send(secondMessage);
                            });
            startSendingLatch.countDown();
            SendReceipt firstReceipt = sendFuture1.get(WAIT.toNanos(), TimeUnit.NANOSECONDS);
            SendReceipt secondReceipt = sendFuture2.get(WAIT.toNanos(), TimeUnit.NANOSECONDS);
            assertEquals(
                    Set.of(0L, 1L), Set.of(firstReceipt.getOffset(), secondReceipt.getOffset()));
            assertNotEquals(firstReceipt.getMessageId(), secondReceipt.getMessageId());
            assertEquals(2, brokerController.getStoredMessageCount());

            // 4. 每个消费者只预取一条；收到后暂停返回，确保两个实例都实际进入监听器。
            CountDownLatch bothConsumersEnteredLatch = new CountDownLatch(2);
            CountDownLatch allowAcknowledgementLatch = new CountDownLatch(1);
            MessageListener messageListener =
                    view -> {
                        consumerThreadSet.add(Thread.currentThread());
                        String body =
                                new String(view.getMessage().getBody(), StandardCharsets.UTF_8);
                        body2Count
                                .computeIfAbsent(body, ignored -> new AtomicInteger())
                                .incrementAndGet();
                        bothConsumersEnteredLatch.countDown();
                        assertTrue(
                                "等待主测试线程允许确认超时",
                                allowAcknowledgementLatch.await(
                                        WAIT.toNanos(), TimeUnit.NANOSECONDS));
                        return ConsumeResult.SUCCESS;
                    };
            try (PushConsumer firstConsumer =
                            new PushConsumerImpl(
                                    firstConsumerClient,
                                    EVENTS_TOPIC,
                                    CONSUMER_GROUP,
                                    messageListener,
                                    consumerConfig);
                    PushConsumer secondConsumer =
                            new PushConsumerImpl(
                                    secondConsumerClient,
                                    EVENTS_TOPIC,
                                    CONSUMER_GROUP,
                                    messageListener,
                                    consumerConfig)) {
                try {
                    firstConsumer.start();
                    secondConsumer.start();
                    assertTrue(
                            "两个消费者未在期限内进入监听器",
                            bothConsumersEnteredLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));

                    // 5. 监听器尚未返回成功，主测试线程能稳定观察到两条消息都未确认。
                    assertEquals(2, brokerController.getRegisteredConsumerCount(CONSUMER_GROUP));
                    assertEquals(2, brokerController.getInFlightMessageCount(CONSUMER_GROUP));
                    assertEquals(2, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
                    assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, firstReceipt));
                    assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, secondReceipt));
                } finally {
                    // 断言失败也先释放监听器，避免资源关闭时仍被实验屏障阻塞。
                    allowAcknowledgementLatch.countDown();
                }

                // 6. 放行后消费者 SDK 经 Ack RPC 确认；等待真实状态，不用 sleep 猜测完成。
                assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, firstReceipt, WAIT));
                assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, secondReceipt, WAIT));
            }
            assertEquals(Set.of(firstBody, secondBody), body2Count.keySet());
            body2Count.values().forEach(count -> assertEquals(1, count.get()));
            assertEquals(0, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));

            // 7. 核对各角色的实际线程，不将同一 JVM 错当作同一执行线程。
            assertEquals(2, producerThreadSet.size());
            assertEquals(2, consumerThreadSet.size());
            assertFalse(brokerThreadSet.isEmpty());
            assertTrue(
                    brokerThreadSet.stream()
                            .allMatch(thread -> thread.getName().startsWith("mq-server-request")));
            assertTrue(
                    consumerThreadSet.stream()
                            .allMatch(thread -> thread.getName().startsWith("mq-consume-worker-")));
            assertTrue(Collections.disjoint(brokerThreadSet, producerThreadSet));
            assertTrue(Collections.disjoint(brokerThreadSet, consumerThreadSet));
            assertTrue(Collections.disjoint(producerThreadSet, consumerThreadSet));
            assertFalse(producerThreadSet.contains(coordinatorThread));
            assertFalse(consumerThreadSet.contains(coordinatorThread));
            assertFalse(brokerThreadSet.contains(coordinatorThread));
        } finally {
            publisherExecutor.shutdownNow();
            assertTrue(publisherExecutor.awaitTermination(WAIT.toNanos(), TimeUnit.NANOSECONDS));
        }
    }

    /**
     * 同一生产者向两个 Topic 发送原始字节，领取后正文保持不变，不经过文本编解码。
     */
    @Test
    public void testOneProducerSendsBinaryBodiesToDifferentTopics() throws Exception {
        // 1. 准备两个 Topic 与字节正文；第一个正文包含 0 和非 UTF-8 字节，不把它解释成字符串。
        byte[] firstBody = {0, 1, (byte) 0xff, (byte) 0x80};
        byte[] secondBody = {10, 20, 30};
        TopicConfig eventsTopicConfig = TopicConfig.builder().topicName(EVENTS_TOPIC).build();
        TopicConfig logsTopicConfig = TopicConfig.builder().topicName(LOGS_TOPIC).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .topic(LOGS_TOPIC)
                        .build();

        DefaultMessageStore messageStore2 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore2)
                        .topic(eventsTopicConfig)
                        .topic(logsTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .build();
        try (BrokerController brokerController = new BrokerController(brokerConfig);
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager clientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            // 2. 在调用点直接给出 Topic 与 byte[]，由同一个生产者分别发送。
            Producer producer = new ProducerImpl(clientManager);
            Message firstMessage = new Message(EVENTS_TOPIC, firstBody);
            Message secondMessage = new Message(LOGS_TOPIC, secondBody);
            SendReceipt firstReceipt = producer.send(firstMessage);
            SendReceipt secondReceipt = producer.send(secondMessage);

            // 3. 按各自队列领取，核对正文没有经过字符串转换，Topic 也没有被固定成同一个值。
            MessageView firstView =
                    clientManager
                            .receive(CONSUMER_GROUP, firstReceipt.getMessageQueue(), 1, 1024)
                            .get(0);
            MessageView secondView =
                    clientManager
                            .receive(CONSUMER_GROUP, secondReceipt.getMessageQueue(), 1, 1024)
                            .get(0);
            assertEquals(EVENTS_TOPIC, firstView.getMessage().getTopic());
            assertEquals(LOGS_TOPIC, secondView.getMessage().getTopic());
            assertArrayEquals(firstBody, firstView.getMessage().getBody());
            assertArrayEquals(secondBody, secondView.getMessage().getBody());

            // 4. 两次确认各自修改原消息的状态，Broker 保存的消息总数仍为两条。
            clientManager.acknowledge(CONSUMER_GROUP, firstView.getReceiptHandle());
            clientManager.acknowledge(CONSUMER_GROUP, secondView.getReceiptHandle());
            assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, firstReceipt));
            assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, secondReceipt));
            assertEquals(2, brokerController.getStoredMessageCount());
        }
    }

    /**
     * 同组 FIFO 的业务重试、转死信和下一条推进都经过网络，不靠单消费线程维持顺序。
     *
     * TODO:
     *  <ol>
     *  <li>生产者入口：{@link com.xhj.mq.model.message.Message#Message(String, byte[], String)} 显式指定消息组 → {@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send} → {@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send0} 先选 Broker → {@link com.xhj.mq.protocol.converter.ProtocolValueConverter#toProtocolMessage} 写入 message_group → {@link com.xhj.mq.client.java.rpc.RpcClientImpl#sendMessage} 调用生成 FutureStub。
     *  </li>
     *  <li>服务端接收：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication#sendMessage} → {@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#sendMessage} → {@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage} → {@link com.xhj.mq.protocol.converter.ProtocolValueConverter#toMessage} 还原分组值 → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage} → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage} 按消息组在 Broker 内选择队列。
     *  </li>
     *  <li>磁盘保存：appendMessage → {@link com.xhj.mq.store.DefaultMessageStore#putMessage} → {@link com.xhj.mq.store.CommitLog#putMessage} → {@link com.xhj.mq.store.codec.JsonMessageCodec#encode(Object)}，保存 CommitLogRecord.storedMessage.message.messageGroup。回到外层 sendMessage 完成检查点提交后才返回发送成功，不是 encode 返回就已提交。
     *  </li>
     *  <li>消费者请求：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start()} → 接收线程 {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#runReceiveEventLoop()} → {@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#receiveMessage()} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#receive(String, com.xhj.mq.model.message.MessageQueue, int, long)} → {@link com.xhj.mq.client.java.rpc.RpcClientImpl#receiveMessage}。请求中的 consumer_group 是读取哪组进度，不是消息组。
     *  </li>
     *  <li>服务端返回内容：{@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication#receiveMessage} → {@link com.xhj.mq.proxy.grpc.v2.DefaultGrpcMessagingActivity#receiveMessage} → {@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage} → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)} 读取原 Message → 返回 Activity 后由 {@link com.xhj.mq.protocol.converter.BrokerProtocolConverter#toProtocolMessageView} 再次保留 message_group。
     *  </li>
     *  <li>SDK 还原：ClientManagerImpl.receive 得到协议响应 → {@link com.xhj.mq.protocol.converter.ClientProtocolConverter#toMessageView} → ProtocolValueConverter.toMessage → {@link com.xhj.mq.client.java.message.MessageViewImpl}，然后 {@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#onReceiveMessageResult} 登记本地缓存，再交给 {@link com.xhj.mq.client.java.impl.consumer.FifoConsumeService#consume}。
     *  </li>
     *  <li>本地调度：FifoConsumeService.consume 在不开加速时直接串行整个批次；开启时 {@link com.xhj.mq.client.java.impl.consumer.FifoConsumeService#getMessageGroupKey} 从每条 Message 取顺序键，建立本批 messageGroup2MessageViewList，再分别 {@link com.xhj.mq.client.java.impl.consumer.FifoConsumeService#consumeIteratively} → {@link com.xhj.mq.client.java.impl.consumer.ConsumeService#consume(com.xhj.mq.model.message.MessageView, java.time.Duration)} → {@link com.xhj.mq.client.java.impl.consumer.ConsumeTask#call()} → 应用监听器。
     *  </li>
     *  <li>结果与推进：{@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#eraseFifoMessage} 在本地失败时保留同一 Message 和消息组，重做当前业务；最终成功或转死信后确认并释放缓存，Future 完成后再进入同一 Iterator 的下一条。结果 RPC 重试也不更改消息组。
     *  </li>
     *  </ol>
     *  本用例全部消息使用同一个消息组，默认不开分组加速；它验证完整网络发送/领取与重试。多个消息组的本批并行及下一批仍被 Broker 阻挡，另看 {@link com.xhj.mq.client.java.impl.consumer.TestFifoMessageConsumption#testAcceleratorDoesNotBypassQueueBatch()}；该测试为聚焦消费侧而直接调用 Broker 发送处理器，两种发送入口不要混淆。
     */
    @Test
    public void testFifoRetriesThenForwardsToDeadLetterQueue() throws Exception {
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore3 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore3)
                        .topic(eventsTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .invisibleDuration(Duration.ofSeconds(10))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager clientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            // 1. 第一条第二次成功，第二条始终失败，第三条只可在第二条转死信后处理。
            Producer producer = new ProducerImpl(clientManager);
            producer.send(
                    new Message(
                            EVENTS_TOPIC, "first".getBytes(StandardCharsets.UTF_8), "article-1"));
            SendReceipt failed =
                    producer.send(
                            new Message(
                                    EVENTS_TOPIC,
                                    "failed".getBytes(StandardCharsets.UTF_8),
                                    "article-1"));
            SendReceipt lastSendReceipt =
                    producer.send(
                            new Message(
                                    EVENTS_TOPIC,
                                    "last".getBytes(StandardCharsets.UTF_8),
                                    "article-1"));
            List<String> attemptList = Collections.synchronizedList(new ArrayList<>());
            try (PushConsumer consumer =
                    new PushConsumerImpl(
                            clientManager,
                            EVENTS_TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                String body =
                                        new String(
                                                view.getMessage().getBody(),
                                                StandardCharsets.UTF_8);
                                attemptList.add(body + ":" + view.getDeliveryAttempt());
                                return body.equals("failed")
                                                || (body.equals("first")
                                                        && view.getDeliveryAttempt() == 1)
                                        ? ConsumeResult.FAILURE
                                        : ConsumeResult.SUCCESS;
                            },
                            3,
                            8)) {
                consumer.start();
                assertTrue(
                        brokerController.awaitAcknowledged(CONSUMER_GROUP, lastSendReceipt, WAIT));
            }
            assertEquals(
                    List.of("first:1", "first:2", "failed:1", "failed:2", "failed:3", "last:1"),
                    attemptList);

            // 2. 从实际 Broker 存储状态检查死信和原消息位置；不添加专供测试的查询接口。
            List<DeadLetterRecord> deadLetterList =
                    brokerController.getBrokerState().getDeadLetters();
            assertEquals(1, deadLetterList.size());
            DeadLetterRecord letter = deadLetterList.get(0);
            assertEquals(failed.getMessageQueue().getTopic(), letter.getTopic());
            assertEquals(failed.getMessageQueue().getQueueId(), letter.getQueueId());
            assertEquals(failed.getOffset(), letter.getOffset());
            assertEquals(3, letter.getDeliveryAttempts());
            assertEquals(
                    "failed",
                    new String(
                            brokerController.readStoredMessage(failed).getBody(),
                            StandardCharsets.UTF_8));
            assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, failed));
        }
    }

    /**
     * 普通失败交回服务端，重新投递会更换凭据；达到上限由服务端转死信。
     */
    @Test
    public void testNormalRedeliveryUsesNewHandlesBeforeDeadLetter() throws Exception {
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore4 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore4)
                        .topic(eventsTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .invisibleDuration(Duration.ofSeconds(10))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager clientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            // 1. 消息最多尝试三次，监听器总是失败。
            SendReceipt receipt =
                    new ProducerImpl(clientManager)
                            .send(
                                    new Message(
                                            EVENTS_TOPIC,
                                            "retry".getBytes(StandardCharsets.UTF_8)));
            Set<ReceiptHandle> receiptHandleSet = ConcurrentHashMap.newKeySet();
            List<Integer> attemptList = Collections.synchronizedList(new ArrayList<>());
            try (PushConsumer consumer =
                    new PushConsumerImpl(
                            clientManager,
                            EVENTS_TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                receiptHandleSet.add(view.getReceiptHandle());
                                attemptList.add(view.getDeliveryAttempt());
                                throw new IllegalStateException("database unavailable");
                            },
                            2,
                            8)) {
                consumer.start();
                assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT));
            }

            // 2. 三次领取对应三个凭据；不是在原投递里直接重复调用三次。
            assertEquals(List.of(1, 2, 3), attemptList);
            assertEquals(3, receiptHandleSet.size());
            assertEquals(1, brokerController.getBrokerState().getDeadLetters().size());
            assertEquals(
                    BrokerController.UNREPORTED_FAILURE_DESCRIPTION,
                    brokerController.getBrokerState().getDeadLetters().get(0).getFailure());
        }
    }

    // ==================== 跨网络的凭据续期与到期 ====================

    /**
     * 服务端使用可控时钟，客户端保持自己的真实时钟，验证两端没有比较绝对 nanoTime。
     */
    @Test
    public void testRenewalMapsOriginalHandleToNewHandleAcrossTcp() throws Exception {
        AtomicLong serverClockAtomicLong = new AtomicLong();
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore5 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore5)
                        .topic(eventsTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .invisibleDuration(Duration.ofSeconds(10))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController =
                        new BrokerController(brokerConfig, serverClockAtomicLong::get);
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager clientManager =
                        new ClientManagerImpl(
                                List.of(
                                        new RpcClientImpl(
                                                "127.0.0.1",
                                                grpcServer.getPort(),
                                                Duration.ofSeconds(3))),
                                () ->
                                        Duration.ofHours(1).toNanos()
                                                + serverClockAtomicLong.get())) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            // 1. 客户端登记最初凭据；Broker 的时钟从 0 开始，和客户端没有共同起点。
            SendReceipt receipt =
                    clientManagerProducer.send(
                            new Message(EVENTS_TOPIC, "slow".getBytes(StandardCharsets.UTF_8)));
            MessageView messageView =
                    clientManager
                            .receive(CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024)
                            .get(0);
            ReceiptHandle originalReceiptHandle = messageView.getReceiptHandle();
            ReceiptHandleManager receiptHandleManager =
                    new ReceiptHandleManager(clientManager, CONSUMER_GROUP, Duration.ofMinutes(1));
            receiptHandleManager.register(originalReceiptHandle);

            // 2. 服务端从 0 到 6 秒，初始 10 秒租期只剩 4 秒，续期生成新凭据。
            serverClockAtomicLong.set(Duration.ofSeconds(6).toNanos());
            receiptHandleManager.renewExpiringReceiptHandles();
            ReceiptHandle renewedReceiptHandle =
                    receiptHandleManager.validateAndGetReceiptHandle(originalReceiptHandle);
            assertNotEquals(originalReceiptHandle, renewedReceiptHandle);
            assertThrows(
                    BadRequestException.class,
                    () -> clientManager.acknowledge(CONSUMER_GROUP, originalReceiptHandle));

            // 3. 第 11 秒已超过原租期，但仍在新租期内；通过原凭据映射取得新凭据再确认。
            serverClockAtomicLong.set(Duration.ofSeconds(11).toNanos());
            clientManager.acknowledge(
                    CONSUMER_GROUP,
                    receiptHandleManager.validateAndGetReceiptHandle(originalReceiptHandle));
            receiptHandleManager.remove(originalReceiptHandle);
            clientManager.acknowledge(CONSUMER_GROUP, renewedReceiptHandle);
            assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));
            assertEquals(0, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
        }
    }

    /**
     * 没续期的旧凭据不能确认重新领取后的投递，错误码须转换回明确的凭据失效异常。
     */
    @Test
    public void testExpiredReceiptCannotAcknowledgeNewDelivery() throws Exception {
        AtomicLong clockAtomicLong = new AtomicLong();
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore6 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore6)
                        .topic(eventsTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .invisibleDuration(Duration.ofSeconds(10))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController =
                        new BrokerController(brokerConfig, clockAtomicLong::get);
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager clientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer clientManagerProducer = new ProducerImpl(clientManager);
            // 1. 第一次领取后直接推进到租期结束，不依赖测试机器运行速度。
            SendReceipt receipt =
                    clientManagerProducer.send(
                            new Message(EVENTS_TOPIC, "expired".getBytes(StandardCharsets.UTF_8)));
            MessageView originalMessageView =
                    clientManager
                            .receive(CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024)
                            .get(0);
            clockAtomicLong.set(Duration.ofSeconds(10).toNanos());
            MessageView nextMessageView =
                    clientManager
                            .receive(CONSUMER_GROUP, receipt.getMessageQueue(), 1, 1024)
                            .get(0);

            // 2. 旧凭据被拒绝，新凭据成功；正文和消息编号仍属于同一条消息。
            assertEquals(originalMessageView.getMessageId(), nextMessageView.getMessageId());
            assertEquals(2, nextMessageView.getDeliveryAttempt());
            BadRequestException expiredReceiptInvalidReceiptHandleException =
                    assertThrows(
                            BadRequestException.class,
                            () ->
                                    clientManager.acknowledge(
                                            CONSUMER_GROUP,
                                            originalMessageView.getReceiptHandle()));
            assertEquals(
                    Code.INVALID_RECEIPT_HANDLE_VALUE,
                    expiredReceiptInvalidReceiptHandleException.getResponseCode());
            clientManager.acknowledge(CONSUMER_GROUP, nextMessageView.getReceiptHandle());
            assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));
        }
    }

    // ==================== 服务端已处理但客户端请求失败 ====================

    /**
     * 同一发送结果不确定场景分别注入服务端错误和 deadline；两组都核对正文只追加一次。
     */
    @Test
    public void testUncertainSendResultsDoNotAutomaticallyResend() throws Exception {
        // 1. Broker 已追加后返回错误，SDK 不自动再次发送。
        {
            TopicConfig eventsTopicConfig =
                    TopicConfig.builder()
                            .topicName(EVENTS_TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();
            SubscriptionGroupConfig consumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(CONSUMER_GROUP)
                            .topic(EVENTS_TOPIC)
                            .build();
            DefaultMessageStore messageStore7 =
                    new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .messageStore(messageStore7)
                            .topic(eventsTopicConfig)
                            .consumerGroup(consumerGroupConfig)
                            .invisibleDuration(Duration.ofSeconds(10))
                            .retryDelay(Duration.ofMillis(10))
                            .build();

            BrokerController brokerController =
                    new BrokerController(brokerConfig) {

                        @Override
                        public SendMessageProcessor getSendMessageProcessor() {
                            return new SendMessageProcessor(this) {
                                @Override
                                public synchronized SendReceipt sendMessage(Message message) {
                                    super.sendMessage(message);
                                    throw new IllegalStateException(
                                            "injected failure after append");
                                }
                            };
                        }
                    };
            try (brokerController;
                    GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                    ClientManager clientManager =
                            BrokerGrpcUtils.createClientManager(
                                    Duration.ofSeconds(3),
                                    new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
                // 1. 服务端先追加，再返回错误；调用方没有取得发送回执。
                assertThrows(
                        InternalErrorException.class,
                        () ->
                                new ProducerImpl(clientManager)
                                        .send(
                                                new Message(
                                                        EVENTS_TOPIC,
                                                        "one".getBytes(StandardCharsets.UTF_8))));

                // 2. 只有一次追加。调用方若主动重发，可能重复，不能把 RPC 失败理解为事务回滚。
                assertEquals(1, brokerController.getStoredMessageCount());
            }
        }

        // 2. Broker 已追加但响应超时，SDK 仍只保留一次发送请求。
        {
            CountDownLatch appendedLatch = new CountDownLatch(1);
            CountDownLatch respondLatch = new CountDownLatch(1);
            TopicConfig eventsTopicConfig =
                    TopicConfig.builder()
                            .topicName(EVENTS_TOPIC)
                            .messageType(MessageType.NORMAL)
                            .queueCount(1)
                            .build();
            SubscriptionGroupConfig consumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(CONSUMER_GROUP)
                            .topic(EVENTS_TOPIC)
                            .build();
            DefaultMessageStore messageStore8 =
                    new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .messageStore(messageStore8)
                            .topic(eventsTopicConfig)
                            .consumerGroup(consumerGroupConfig)
                            .invisibleDuration(Duration.ofSeconds(10))
                            .retryDelay(Duration.ofMillis(10))
                            .build();

            BrokerController brokerController1 =
                    new BrokerController(brokerConfig) {

                        @Override
                        public SendMessageProcessor getSendMessageProcessor() {
                            return new SendMessageProcessor(this) {
                                @Override
                                public SendReceipt sendMessage(Message message) {
                                    SendReceipt receipt = super.sendMessage(message);
                                    appendedLatch.countDown();
                                    try {
                                        if (!respondLatch.await(10, TimeUnit.SECONDS)) {
                                            throw new IllegalStateException(
                                                    "test did not release response");
                                        }
                                    } catch (InterruptedException interruptedException) {
                                        Thread.currentThread().interrupt();
                                    }
                                    return receipt;
                                }
                            };
                        }
                    };
            ExecutorService callerExecutor = Executors.newSingleThreadExecutor();
            try (brokerController1;
                    GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
                    ClientManager clientManager1 =
                            BrokerGrpcUtils.createClientManager(
                                    Duration.ofSeconds(1),
                                    new InetSocketAddress("127.0.0.1", grpcServer1.getPort()))) {
                Producer clientManager1Producer = new ProducerImpl(clientManager1);
                // 1. 服务端先保存，再暂停响应；等待信号确保超时发生在保存之后。
                Future<SendReceipt> sendFuture =
                        callerExecutor.submit(
                                () ->
                                        clientManager1Producer.send(
                                                new Message(
                                                        EVENTS_TOPIC,
                                                        "deadline"
                                                                .getBytes(
                                                                        StandardCharsets.UTF_8))));
                try {
                    assertTrue(appendedLatch.await(10, TimeUnit.SECONDS));
                    ExecutionException executionException =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> sendFuture.get(5, TimeUnit.SECONDS));

                    // 2. 客户端收到 DEADLINE_EXCEEDED，服务端只有一次追加，没有隐式重发。
                    assertTrue(executionException.getCause() instanceof ProxyTimeoutException);
                    ProxyTimeoutException rpcTransientRpcException =
                            (ProxyTimeoutException) executionException.getCause();
                    assertEquals(-1, rpcTransientRpcException.getResponseCode());
                    StatusRuntimeException statusStatusRuntimeException =
                            (StatusRuntimeException) rpcTransientRpcException.getCause();
                    assertEquals(
                            Status.Code.DEADLINE_EXCEEDED,
                            statusStatusRuntimeException.getStatus().getCode());
                    assertEquals(1, brokerController1.getStoredMessageCount());
                } finally {
                    respondLatch.countDown();
                }
            } finally {
                callerExecutor.shutdownNow();
                assertTrue(callerExecutor.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    /**
     * FIFO 本地再次执行业务不重新领取、不发送次数登记请求；同组下一条仍等待完整结果。
     */
    @Test
    public void testFifoLocalRetriesPreserveDeliveryAndMessageOrder() throws Exception {
        // 1. 统计 Broker 实际交给消费者的消息数；FIFO 的第二次本地业务不计为新领取。
        AtomicInteger receivedMessagesAtomicInteger = new AtomicInteger();
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore9 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore9)
                        .topic(eventsTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .invisibleDuration(Duration.ofSeconds(10))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        BrokerController brokerController =
                new BrokerController(brokerConfig) {

                    @Override
                    public PopMessageProcessor getPopMessageProcessor() {
                        return new PopMessageProcessor(this) {
                            @Override
                            public synchronized List<MessageView> receiveMessage(
                                    String group,
                                    MessageQueue messageQueue,
                                    int maxMessages,
                                    long maxBytes) {
                                List<MessageView> messageViewList =
                                        super.receiveMessage(
                                                group, messageQueue, maxMessages, maxBytes);
                                receivedMessagesAtomicInteger.addAndGet(messageViewList.size());
                                return messageViewList;
                            }
                        };
                    }
                };
        try (brokerController;
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager clientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer producer = new ProducerImpl(clientManager);
            SendReceipt sendReceipt1 =
                    producer.send(
                            new Message(
                                    EVENTS_TOPIC,
                                    "first".getBytes(StandardCharsets.UTF_8),
                                    "article-1"));
            SendReceipt sendReceipt2 =
                    producer.send(
                            new Message(
                                    EVENTS_TOPIC,
                                    "next".getBytes(StandardCharsets.UTF_8),
                                    "article-1"));
            List<String> attemptList = Collections.synchronizedList(new ArrayList<>());

            // 2. 第一条首次业务失败；SDK 本地重试成功后，第二条业务才可以开始。
            try (PushConsumer consumer =
                    new PushConsumerImpl(
                            clientManager,
                            EVENTS_TOPIC,
                            CONSUMER_GROUP,
                            view -> {
                                String body =
                                        new String(
                                                view.getMessage().getBody(),
                                                StandardCharsets.UTF_8);
                                attemptList.add(body + ":" + view.getDeliveryAttempt());
                                if (body.equals("first") && view.getDeliveryAttempt() == 1) {
                                    throw new IllegalStateException("模拟第一次业务读取失败");
                                }
                                return ConsumeResult.SUCCESS;
                            },
                            2,
                            8)) {
                consumer.start();
                assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, sendReceipt1, WAIT));
                assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, sendReceipt2, WAIT));
            }

            // 3. Broker 只返回两条消息，监听器执行三次；本地重试不使第二条越过第一条。
            assertEquals(2, receivedMessagesAtomicInteger.get());
            assertEquals(List.of("first:1", "first:2", "next:1"), attemptList);
        }
    }

    /**
     * 死信请求和确认请求短暂失败时，只重试请求，不再次执行已经完成的三次业务。
     */
    @Test
    public void testDeadLetterAndAckFailuresDoNotRepeatBusiness() throws Exception {
        AtomicInteger deadLetterRequestsAtomicInteger = new AtomicInteger();
        AtomicInteger ackRequestsAtomicInteger = new AtomicInteger();
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.FIFO)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore10 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore10)
                        .topic(eventsTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .invisibleDuration(Duration.ofSeconds(10))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            // 1. Broker 正常保存死信和确认原消息；只在 gRPC 返回第一份成功响应时注入故障。
            Server server =
                    NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                            .addService(GrpcMessagingApplication.create(brokerController))
                            .intercept(
                                    dropFirstResultResponses(
                                            deadLetterRequestsAtomicInteger,
                                            ackRequestsAtomicInteger))
                            .build()
                            .start();
            try (ClientManager clientManager =
                    BrokerGrpcUtils.createClientManager(
                            Duration.ofSeconds(3),
                            new InetSocketAddress("127.0.0.1", server.getPort()))) {
                Producer clientManagerProducer = new ProducerImpl(clientManager);
                SendReceipt receipt =
                        clientManagerProducer.send(
                                new Message(
                                        EVENTS_TOPIC,
                                        "failed".getBytes(StandardCharsets.UTF_8),
                                        "group"));
                AtomicInteger callsAtomicInteger = new AtomicInteger();
                try (PushConsumer consumer =
                        new PushConsumerImpl(
                                clientManager,
                                EVENTS_TOPIC,
                                CONSUMER_GROUP,
                                view -> {
                                    callsAtomicInteger.incrementAndGet();
                                    return ConsumeResult.FAILURE;
                                },
                                2,
                                8)) {
                    consumer.start();
                    assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT));
                }

                // 2. 保存请求共三次、确认共两次；成功响应丢失只重发结果请求，不重新执行业务。
                assertEquals(3, callsAtomicInteger.get());
                assertEquals(3, deadLetterRequestsAtomicInteger.get());
                assertEquals(2, ackRequestsAtomicInteger.get());
                assertEquals(1, brokerController.getBrokerState().getDeadLetters().size());
            } finally {
                server.shutdownNow();
                assertTrue(server.awaitTermination(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            }
        }
    }

    /**
     * 转死信和 Ack 的第一次成功响应不发给客户端，改为返回 UNAVAILABLE。
     * Broker 仍正常处理请求，从而区分“已处理但响应丢失”与“Broker 拒绝请求”。
     */
    private ServerInterceptor dropFirstResultResponses(
            AtomicInteger deadLetterRequestsAtomicInteger, AtomicInteger ackRequestsAtomicInteger) {
        return new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call,
                    Metadata headers,
                    ServerCallHandler<ReqT, RespT> serverCallHandler) {
                String method = call.getMethodDescriptor().getBareMethodName();
                boolean dropResponse =
                        switch (method) {
                            case "ForwardMessageToDeadLetterQueue" ->
                                    deadLetterRequestsAtomicInteger.incrementAndGet() == 1;
                            case "AckMessage" -> ackRequestsAtomicInteger.incrementAndGet() == 1;
                            default -> false;
                        };
                if (!dropResponse) {
                    return serverCallHandler.startCall(call, headers);
                }

                ServerCall<ReqT, RespT> responseCall =
                        new SimpleForwardingServerCall<>(call) {
                            @Override
                            public void sendMessage(RespT response) {
                                // 只丢弃成功响应体，不能跳过 Broker 操作。
                            }

                            @Override
                            public void close(Status status, Metadata trailers) {
                                Status result = status.isOk() ? Status.UNAVAILABLE : status;
                                super.close(result, trailers);
                            }
                        };
                return serverCallHandler.startCall(responseCall, headers);
            }
        };
    }

    // ==================== 关闭、中断与输入校验 ====================

    /**
     * 服务端取消领取不是本地关闭，消费者应停止接收，并在关闭时报告原因。
     */
    @Test
    public void testRemoteCancellationIsReportedAsReceiveFailure() throws Exception {
        // 1. Broker 接受路由与登记，但取消消费者发出的领取 RPC。
        TopicConfig topicConfig = TopicConfig.builder().topicName(EVENTS_TOPIC).build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore11 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore11)
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .build();
        AtomicInteger unregisterRequestsAtomicInteger = new AtomicInteger();
        String unregisterRejection = "暂不允许注销";
        BrokerController brokerController =
                new BrokerController(brokerConfig) {

                    @Override
                    public ClientManageProcessor getClientManageProcessor() {
                        return new ClientManageProcessor(this) {
                            @Override
                            public synchronized void unregisterClient(String clientId) {
                                if (unregisterRequestsAtomicInteger.incrementAndGet() == 1) {
                                    throw new IllegalStateException(unregisterRejection);
                                }
                                super.unregisterClient(clientId);
                            }
                        };
                    }
                };

        ExecutorService requestExecutor = Executors.newFixedThreadPool(2);
        io.grpc.Server grpcServer =
                io.grpc.netty.NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                        .executor(requestExecutor)
                        .addService(GrpcMessagingApplication.create(brokerController))
                        .intercept(
                                new io.grpc.ServerInterceptor() {
                                    @Override
                                    public <ReqT, RespT>
                                            io.grpc.ServerCall.Listener<ReqT> interceptCall(
                                                    io.grpc.ServerCall<ReqT, RespT> call,
                                                    io.grpc.Metadata headers,
                                                    io.grpc.ServerCallHandler<ReqT, RespT> next) {
                                        if ("ReceiveMessage"
                                                .equals(
                                                        call.getMethodDescriptor()
                                                                .getBareMethodName())) {
                                            call.close(
                                                    Status.CANCELLED.withDescription("服务端取消领取"),
                                                    new io.grpc.Metadata());
                                            return new io.grpc.ServerCall.Listener<ReqT>() {};
                                        }
                                        return next.startCall(call, headers);
                                    }
                                })
                        .build()
                        .start();
        try (brokerController;
                ClientManager clientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(2),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
                PushConsumer consumer =
                        new PushConsumerImpl(
                                clientManager,
                                EVENTS_TOPIC,
                                CONSUMER_GROUP,
                                view -> ConsumeResult.SUCCESS,
                                1,
                                1)) {
            // 2. 退出前记录远端取消，不把它识别成关闭线程发出的本地中断。
            consumer.start();
            Throwable throwable = consumer.awaitFailure(Duration.ofSeconds(5));
            assertEquals(ClientException.class, throwable.getClass());
            assertEquals(Status.Code.CANCELLED, Status.fromThrowable(throwable).getCode());

            // 3. 注销被拒绝也不能盖过停止接收的原因；再次关闭可以完成注销。
            IllegalStateException illegalStateException =
                    assertThrows(IllegalStateException.class, consumer::close);
            assertSame(throwable, illegalStateException.getCause());
            assertEquals(1, illegalStateException.getSuppressed().length);
            assertEquals(
                    unregisterRejection, illegalStateException.getSuppressed()[0].getMessage());
            assertFalse(consumer.isTerminated());

            illegalStateException = assertThrows(IllegalStateException.class, consumer::close);
            assertSame(throwable, illegalStateException.getCause());
            assertEquals(0, illegalStateException.getSuppressed().length);
            assertTrue(consumer.isTerminated());
        } finally {
            grpcServer.shutdownNow();
            requestExecutor.shutdownNow();
            assertTrue(grpcServer.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(requestExecutor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    /**
     * 消费者关闭会中断尚未完成的阻塞 RPC；这种本地取消不能误报成接收故障。
     */
    @Test
    public void testCloseCancelsOutstandingReceiveWithoutReportingFatalFailure() throws Exception {
        CountDownLatch requestedLatch = new CountDownLatch(1);
        CountDownLatch releaseLatch = new CountDownLatch(1);
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore12 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore12)
                        .topic(eventsTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .invisibleDuration(Duration.ofSeconds(10))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        BrokerController brokerController =
                new BrokerController(brokerConfig) {

                    @Override
                    public PopMessageProcessor getPopMessageProcessor() {
                        return new PopMessageProcessor(this) {
                            @Override
                            public List<MessageView> receiveMessage(
                                    String group,
                                    MessageQueue messageQueue,
                                    int count,
                                    long bytes) {
                                requestedLatch.countDown();
                                try {
                                    if (!releaseLatch.await(10, TimeUnit.SECONDS)) {
                                        throw new IllegalStateException(
                                                "test did not release receive");
                                    }
                                } catch (InterruptedException interruptedException) {
                                    Thread.currentThread().interrupt();
                                }
                                return List.of();
                            }
                        };
                    }
                };
        try (brokerController;
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager clientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()));
                PushConsumer consumer =
                        new PushConsumerImpl(
                                clientManager,
                                EVENTS_TOPIC,
                                CONSUMER_GROUP,
                                view -> ConsumeResult.SUCCESS,
                                2,
                                8)) {
            // 1. 服务请求线程停在 receive，客户端接收线程正在等待网络响应。
            consumer.start();
            try {
                assertTrue(requestedLatch.await(10, TimeUnit.SECONDS));

                // 2. close 中断客户端等待并正常注销；服务端请求线程没有被当成客户端线程直接关闭。
                consumer.close();
                assertTrue(consumer.isTerminated());
            } finally {
                releaseLatch.countDown();
            }
        }
    }

    /**
     * 关闭一个 Channel 不影响其他连接或服务端；服务端参数拒绝不会被误报成网络不可用。
     */
    @Test
    public void testClientCloseAndServerValidation() throws Exception {
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName(EVENTS_TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder()
                        .groupName(CONSUMER_GROUP)
                        .topic(EVENTS_TOPIC)
                        .build();
        DefaultMessageStore messageStore13 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore13)
                        .topic(eventsTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .invisibleDuration(Duration.ofSeconds(10))
                        .retryDelay(Duration.ofMillis(10))
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
                GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                ClientManager remainingClientManager =
                        BrokerGrpcUtils.createClientManager(
                                Duration.ofSeconds(3),
                                new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
            Producer remainingClientManagerProducer = new ProducerImpl(remainingClientManager);
            // 1. 另一个连接独立创建和关闭，原服务继续运行。
            try (ClientManager closedClientManager =
                    BrokerGrpcUtils.createClientManager(
                            Duration.ofSeconds(3),
                            new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
                assertEquals(
                        EVENTS_TOPIC,
                        closedClientManager.getTopicRouteData(EVENTS_TOPIC).getTopic());
            }
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            remainingClientManagerProducer.send(
                                    new Message("wrong-topic", new byte[] {1})));
            SendReceipt receipt =
                    remainingClientManagerProducer.send(
                            new Message(
                                    EVENTS_TOPIC,
                                    "still available".getBytes(StandardCharsets.UTF_8)));
            assertEquals(0, receipt.getOffset());

            // 2. 服务端停机后，请求有超时上限且报告 gRPC 错误，不再退回直接调用 Broker。
            grpcServer.close();
            assertThrows(
                    ProxyTimeoutException.class,
                    () ->
                            remainingClientManagerProducer.send(
                                    new Message(
                                            EVENTS_TOPIC,
                                            "offline".getBytes(StandardCharsets.UTF_8))));
            assertEquals(1, brokerController.getStoredMessageCount());
        }
    }

    @Test
    public void testRpcMethodsCheckRequiredInputsBeforeCallingStub() throws Exception {
        // 1. 只装配真实通信资源，不启动服务；模型参数应在 SDK 边界检查，不进入 FutureStub。
        try (ClientManager clientManager =
                new ClientManagerImpl(
                        List.of(new RpcClientImpl("127.0.0.1", 1, Duration.ofSeconds(1))))) {
            Producer producer = new ProducerImpl(clientManager);
            // 2. 路由与发送输入先检查；无效对象不触发网络请求。
            assertThrows(
                    IllegalArgumentException.class, () -> clientManager.getTopicRouteData(null));
            assertThrows(
                    IllegalArgumentException.class, () -> clientManager.getTopicRouteData(" "));
            assertEquals(
                    "message",
                    assertThrows(NullPointerException.class, () -> producer.send(null))
                            .getMessage());
            assertEquals(
                    "queue",
                    assertThrows(
                                    NullPointerException.class,
                                    () -> clientManager.receive(CONSUMER_GROUP, null, 1, 1024))
                            .getMessage());
            // 3. 消费结果必须提供本次领取凭据，失败原因可以为空。
            assertEquals(
                    "handle",
                    assertThrows(
                                    NullPointerException.class,
                                    () -> clientManager.acknowledge(CONSUMER_GROUP, null))
                            .getMessage());
            assertEquals(
                    "handle",
                    assertThrows(
                                    NullPointerException.class,
                                    () ->
                                            clientManager.changeInvisibleDuration(
                                                    CONSUMER_GROUP, null, 100))
                            .getMessage());
            assertEquals(
                    "handle",
                    assertThrows(
                                    NullPointerException.class,
                                    () ->
                                            clientManager.forwardMessageToDeadLetterQueue(
                                                    CONSUMER_GROUP, null, 3, null))
                            .getMessage());
            // 4. 管理操作同样先检查当前模型的必要身份，不为测试保留旧 RpcClient 模型方法。
            assertEquals(
                    "topic",
                    assertThrows(
                                    NullPointerException.class,
                                    () ->
                                            clientManager.registerConsumer(
                                                    null, CONSUMER_GROUP, "client"))
                            .getMessage());
            assertEquals(
                    "clientId",
                    assertThrows(
                                    NullPointerException.class,
                                    () -> clientManager.unregisterConsumer(EVENTS_TOPIC, null))
                            .getMessage());
        }
    }
}
