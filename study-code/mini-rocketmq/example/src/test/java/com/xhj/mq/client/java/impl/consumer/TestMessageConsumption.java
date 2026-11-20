package com.xhj.mq.client.java.impl.consumer;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.broker.processor.AckMessageProcessor;
import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.exception.BadRequestException;
import com.xhj.mq.client.java.exception.InternalErrorException;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.ClientManagerImpl;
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
import com.xhj.mq.protocol.AckMessageRequest;
import com.xhj.mq.protocol.ReceiveMessageRequest;
import com.xhj.mq.protocol.SendMessageRequest;
import com.xhj.mq.proxy.common.ProxyException;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.StoreTestUtils;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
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
import java.util.concurrent.atomic.AtomicLong;

/**
 * TestMessageConsumption
 *
 * @author XJks
 * @description 先逐步观察一条消息，再改变并发、缓存与失败条件；不依赖文章或商品业务。
 * <p>完整入口为 {@link #testSendReceiveConsumeAndAcknowledge()}；
 * 缓存条数和字节数对照见 {@link #testRunningMessagesCountTowardsCacheLimits()}。
 */
public class TestMessageConsumption {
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
     * 用于与已配置 Topic 区分的另一个 Topic 名称。
     */
    private static final String OTHER_TOPIC = "other";

    /**
     * 等待条件的上限，不是靠等待这段时间推测线程已经完成。
     */
    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);

    // ==================== 发送、保存与确认 ====================

    /**
     * 完整入口：发送成功、监听器正在执行、确认完成是三个不同的观察时刻。
     *
     * <ol>
     *   <li>{@link Producer#send(Message)} → {@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send0(Message)} → {@link com.xhj.mq.client.java.rpc.RpcClientImpl#sendMessage} → 网络调用 →
     *       {@link GrpcMessagingApplication#sendMessage(SendMessageRequest, StreamObserver)} →
     *       {@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage} →
     *       {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)} →
     *       {@link com.xhj.mq.store.DefaultMessageStore#putMessage} → {@link com.xhj.mq.store.CommitLog#putMessage} 保存正文，
     *       {@link com.xhj.mq.store.DefaultMessageStore#save()} 提交日志、队列索引与进度检查点后返回回执。
     *   <li>{@link PushConsumer#start()} 启动接收线程，调用每队列的 {@link ProcessQueue#receiveMessage()}，再由
     *       {@link RpcClientImpl#receiveMessage} 发送领取请求，服务端
     *       {@link GrpcMessagingApplication#receiveMessage(ReceiveMessageRequest, StreamObserver)} 调用
     *       {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int, long)} 登记本次投递。
     *   <li>{@link StandardConsumeService#consume(ProcessQueue, List)} 逐条调用 {@link
     *       ConsumeService#consume(MessageView)} 创建并提交任务，工作线程在 {@link ConsumeTask#call()} 中调用 {@link MessageListener#consume(MessageView)}。
     *   <li>监听器成功后，{@link ProcessQueueImpl#eraseMessage} 选择确认分支，
     *       {@link ProcessQueueImpl#ackMessage(MessageView)} 经 {@link PushConsumerImpl#ackMessage(MessageView)} 通过 {@link
     *       ReceiptHandleManager#getReceiptHandle(ReceiptHandle)} 取得续期后的当前凭据，再调用 {@link
     *       RpcClientImpl#ackMessage} 发出确认。服务端
     *       {@link GrpcMessagingApplication#ackMessage(AckMessageRequest, StreamObserver)} 再调用
     *       {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage(String, ReceiptHandle)}。
     *   <li>{@link ProcessQueue#evictCache(MessageView)} 移除客户端缓存，释放下次接收的容量。
     *   <li>{@link PushConsumer#close(Duration)} 等待任务连同确认步骤退出。
     * </ol>
     * <p>
     * TODO:
     *  测试通过 Broker 直接观察状态，但生产者和消费者只走真实网络连接；
     *  观察手段不等于应用可以共享远端 Broker 对象。可在上述客户端和服务端入口分别下断点。
     */
    @Test
    public void testSendReceiveConsumeAndAcknowledge() throws Exception {
        // 1. 只发一条正文为 hello 的消息：已保存 1 条，尚未领取，也尚未确认。
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).queueCount(1).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .capacity(10)
                        .maxMessageBytes(1024)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            Producer producer = new ProducerImpl(brokerClientManager);
            SendReceipt receipt =
                    producer.send(new Message(TOPIC, "hello".getBytes(StandardCharsets.UTF_8)));
            assertEquals(0, receipt.getOffset());
            assertEquals(1, brokerController.getStoredMessageCount());
            assertEquals(1, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
            assertEquals(0, brokerController.getInFlightMessageCount(CONSUMER_GROUP));

            // 2. 构造不启动。监听器进入后先暂停，让测试线程能稳定观察“处理未完成”的状态。
            CountDownLatch listenerEnteredLatch = new CountDownLatch(1);
            CountDownLatch allowSuccessLatch = new CountDownLatch(1);
            PushConsumer consumer =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            message -> {
                                assertEquals(
                                        "hello",
                                        new String(
                                                message.getMessage().getBody(),
                                                StandardCharsets.UTF_8));
                                listenerEnteredLatch.countDown();
                                assertTrue(
                                        "等待允许处理成功的信号超时",
                                        allowSuccessLatch.await(
                                                WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                                return ConsumeResult.SUCCESS;
                            },
                            1,
                            1);
            assertEquals(0, consumer.getCachedMessageCount());
            assertEquals(0, brokerController.getInFlightMessageCount(CONSUMER_GROUP));
            try {
                consumer.start();
                assertTrue(
                        "等待监听器进入超时",
                        listenerEnteredLatch.await(WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));

                // 3. 在监听器返回前检查两端状态，确认消息仍未完成消费。
                // TODO:Broker 返回领取结果不代表业务已完成；监听器未返回 SUCCESS 时，两端都应保留待确认状态。
                assertEquals(1, brokerController.getInFlightMessageCount(CONSUMER_GROUP));
                assertEquals(1, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
                assertEquals(1, consumer.getCachedMessageCount());
                assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));

                // 4. 放行监听器，先等 Broker 确认，再关闭等待客户端移除缓存，避免跨线程观察的时间差。
                allowSuccessLatch.countDown();
                assertTrue(
                        brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
                consumer.close();
                assertEquals(0, brokerController.getInFlightMessageCount(CONSUMER_GROUP));
                assertEquals(0, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
                assertEquals(0, consumer.getCachedMessageCount());
                assertTrue(consumer.isTerminated());

                // 5. 确认改变处理进度，不删除原始消息：正文仍可按发送回执读出。
                assertEquals(1, brokerController.getStoredMessageCount());
                assertEquals(
                        "hello",
                        new String(
                                brokerController.readStoredMessage(receipt).getBody(),
                                StandardCharsets.UTF_8));
            } finally {
                allowSuccessLatch.countDown();
                consumer.close();
            }
        }
    }

    /**
     * 普通发送轮询两个队列；偏移是各队列内部的位置，不是全局递增编号。
     */
    @Test
    public void testRoundRobinQueuesAndImmutableMessageBody() throws Exception {
        // 1. 第一次发送后修改调用方数组和 getter 返回值，都不能修改已保存正文。
        TopicConfig twoQueueTopicConfig =
                TopicConfig.builder().topicName(TOPIC).queueCount(2).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore2 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore2)
                        .topic(twoQueueTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .capacity(3)
                        .maxMessageBytes(10)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            Producer producer = new ProducerImpl(brokerClientManager);
            byte[] body = {1};
            Message message = new Message(TOPIC, body);
            SendReceipt sendReceipt1 = producer.send(message);
            body[0] = 9;
            message.getBody()[0] = 8;
            assertArrayEquals(
                    new byte[]{1}, brokerController.readStoredMessage(sendReceipt1).getBody());

            // 2. 三次发送依次写队列 0、1、0；各队列从偏移 0 开始，第三次是队列 0 的偏移 1。
            SendReceipt sendReceipt2 = producer.send(new Message(TOPIC, new byte[]{2}));
            SendReceipt sendReceipt3 = producer.send(new Message(TOPIC, new byte[]{3}));
            assertEquals(
                    new MessageQueue(brokerController.getConfig().getBrokerName(), TOPIC, 0),
                    sendReceipt1.getMessageQueue());
            assertEquals(
                    new MessageQueue(brokerController.getConfig().getBrokerName(), TOPIC, 1),
                    sendReceipt2.getMessageQueue());
            assertEquals(
                    new MessageQueue(brokerController.getConfig().getBrokerName(), TOPIC, 0),
                    sendReceipt3.getMessageQueue());
            assertEquals(0, sendReceipt1.getOffset());
            assertEquals(0, sendReceipt2.getOffset());
            assertEquals(1, sendReceipt3.getOffset());
        }
    }

    /**
     * 发送回执用于定位原文，投递凭据用于确认；凭据不能靠队列和偏移自行拼造。
     */
    @Test
    public void testAcknowledgementValidatesDeliveryAndIsIdempotent() throws Exception {
        // 1. 手动走 Broker 接收边界，取得这次投递的真实凭据。
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).queueCount(1).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore3 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore3)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .capacity(2)
                        .maxMessageBytes(10)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt receipt =
                    new ProducerImpl(brokerClientManager).send(new Message(TOPIC, new byte[]{1}));
            MessageView messageView =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .get(0);
            ReceiptHandle receiptHandle = messageView.getReceiptHandle();
            ReceiptHandle forgedReceiptHandle =
                    new ReceiptHandle(receipt.getMessageQueue(), 0, "invented-delivery");

            // 2. 错误消费者组、伪造凭据都不能确认。另一 Broker 即使位置相同也不能使用本次凭据。
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            brokerController
                                    .getAckMessageProcessor()
                                    .ackMessage(OTHER_TOPIC, receiptHandle));
            assertThrows(
                    ProxyException.class,
                    () ->
                            brokerController
                                    .getAckMessageProcessor()
                                    .ackMessage(CONSUMER_GROUP, forgedReceiptHandle));

            DefaultMessageStore messageStore4 =
                    new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
            BrokerConfig otherBrokerConfig =
                    BrokerConfig.builder()
                            .messageStore(messageStore4)
                            .topic(topicConfig)
                            .consumerGroup(consumerGroupConfig)
                            .capacity(2)
                            .maxMessageBytes(10)
                            .build();

            try (BrokerController otherBrokerController = new BrokerController(otherBrokerConfig);
                 GrpcServer otherBrokerGrpcServer =
                         new GrpcServer(otherBrokerController, 0).start();
                 ClientManager otherBrokerClientManager =
                         BrokerGrpcUtils.createClientManager(
                                 Duration.ofSeconds(5),
                                 new InetSocketAddress(
                                         "127.0.0.1", otherBrokerGrpcServer.getPort()))) {
                SendReceipt otherReceipt =
                        new ProducerImpl(otherBrokerClientManager)
                                .send(new Message(TOPIC, new byte[]{1}));
                otherBrokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, otherReceipt.getMessageQueue(), 1);
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                otherBrokerController
                                        .getAckMessageProcessor()
                                        .ackMessage(CONSUMER_GROUP, receiptHandle));
                assertThrows(
                        IllegalArgumentException.class,
                        () -> brokerController.readStoredMessage(otherReceipt));
                assertEquals(1, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));

                // 3. RPC 准备阶段解析过 H1，不代表稍后仍有效；两次调用之间续期后，确认必须复核并拒绝 H1。
                ReceiptHandle parsedReceiptHandle =
                        brokerController.findReceiptHandle(
                                CONSUMER_GROUP, receiptHandle.getDeliveryId());
                ReceiptHandle renewedReceiptHandle =
                        brokerController
                                .getChangeInvisibleTimeProcessor()
                                .changeInvisibleDuration(
                                        CONSUMER_GROUP,
                                        parsedReceiptHandle,
                                        brokerConfig.getInvisibleDuration().toNanos());
                assertThrows(
                        ProxyException.class,
                        () ->
                                brokerController
                                        .getAckMessageProcessor()
                                        .ackMessage(CONSUMER_GROUP, parsedReceiptHandle));
                assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));

                // 4. 同一当前凭据确认两次只计数一次，原文仍在，已领取消息不再重复领取。
                brokerController
                        .getAckMessageProcessor()
                        .ackMessage(CONSUMER_GROUP, renewedReceiptHandle);
                brokerController
                        .getAckMessageProcessor()
                        .ackMessage(CONSUMER_GROUP, renewedReceiptHandle);
                assertEquals(0, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
                assertEquals(1, brokerController.getStoredMessageCount());
                assertTrue(
                        brokerController
                                .getPopMessageProcessor()
                                .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                                .isEmpty());
            }
        }
    }

    // ==================== 并发接收与缓存限制 ====================

    /**
     * 普通与 FIFO 的业务 Future 都不等待确认；确认响应丢失只重试请求，FIFO 的结果处理 Future 还必须等待释放通知。
     * <p>直接组装缓存与消费策略以控制观察时刻；应用层 SDK 用法仍见完整发送消费案例。
     */
    @Test
    public void testCompletionIncludesResultRetryAndCacheRelease() throws Exception {
        for (MessageType messageType : List.of(MessageType.NORMAL, MessageType.FIFO)) {
            // 1. 同一环境对比两种结果契约：业务 Future 都先结束，FIFO 另等结果处理 Future。
            TopicConfig topicConfig =
                    TopicConfig.builder().topicName(TOPIC).messageType(messageType).build();
            SubscriptionGroupConfig subscriptionGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(CONSUMER_GROUP)
                            .topic(TOPIC)
                            .build();
            DefaultMessageStore messageStore5 =
                    new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .messageStore(messageStore5)
                            .topic(topicConfig)
                            .consumerGroup(subscriptionGroupConfig)
                            .maxMessageBytes(10)
                            .invisibleDuration(Duration.ofSeconds(20))
                            .retryDelay(Duration.ofMillis(10))
                            .build();
            ConsumerConfig consumerConfig =
                    ConsumerConfig.builder()
                            .cachedMessageCountPerQueue(1)
                            .cachedMessageBytesPerQueue(10)
                            .receiveBatchSize(1)
                            .build();
            CountDownLatch acknowledgementStoredLatch = new CountDownLatch(1);
            CountDownLatch allowResultRetryLatch = new CountDownLatch(1);
            CountDownLatch releaseEnteredLatch = new CountDownLatch(1);
            CountDownLatch allowReleaseCompletionLatch = new CountDownLatch(1);
            CountDownLatch releaseCompletedLatch = new CountDownLatch(1);
            CountDownLatch allowBusinessResultLatch = new CountDownLatch(1);
            AtomicInteger acknowledgementsAtomicInteger = new AtomicInteger();
            AtomicInteger businessCallsAtomicInteger = new AtomicInteger();
            List<Throwable> failureList = new CopyOnWriteArrayList<>();
            BrokerController brokerController =
                    new BrokerController(brokerConfig) {

                        @Override
                        public AckMessageProcessor getAckMessageProcessor() {
                            return new AckMessageProcessor(this) {
                                @Override
                                public void ackMessage(String group, ReceiptHandle receiptHandle) {
                                    super.ackMessage(group, receiptHandle);
                                    if (acknowledgementsAtomicInteger.incrementAndGet() == 1) {
                                        acknowledgementStoredLatch.countDown();
                                        try {
                                            assertTrue(
                                                    "等待允许结果重试超时",
                                                    allowResultRetryLatch.await(
                                                            WAIT_TIMEOUT.toNanos(),
                                                            TimeUnit.NANOSECONDS));
                                        } catch (InterruptedException interruptedException) {
                                            Thread.currentThread().interrupt();
                                            throw Status.CANCELLED
                                                    .withCause(interruptedException)
                                                    .asRuntimeException();
                                        }
                                        throw Status.UNAVAILABLE
                                                .withDescription("Broker 已确认，但首次响应丢失")
                                                .asRuntimeException();
                                    }
                                }
                            };
                        }
                    };
            try (brokerController;
                 GrpcServer grpcServer = new GrpcServer(brokerController, 0).start();
                 ClientManager clientManager =
                         new ClientManagerImpl(
                                 List.of(
                                         new RpcClientImpl(
                                                 "127.0.0.1",
                                                 grpcServer.getPort(),
                                                 WAIT_TIMEOUT)))) {
                Producer clientManagerProducer = new ProducerImpl(clientManager);
                MessageListener messageListener =
                        messageView -> {
                            businessCallsAtomicInteger.incrementAndGet();
                            assertTrue(
                                    "等待发布业务结果超时",
                                    allowBusinessResultLatch.await(
                                            WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                            return ConsumeResult.SUCCESS;
                        };
                // 2. 不启动接收线程，手动登记本条领取；消费者仍负责服务和共享资源的组装。
                try (PushConsumerImpl consumer =
                             new PushConsumerImpl(
                                     clientManager,
                                     TOPIC,
                                     CONSUMER_GROUP,
                                     messageListener,
                                     consumerConfig) {
                                 @Override
                                 protected void onMessageReleased() {
                                     releaseEnteredLatch.countDown();
                                     try {
                                         assertTrue(
                                                 "等待释放通知放行超时",
                                                 allowReleaseCompletionLatch.await(
                                                         WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                                     } catch (InterruptedException interruptedException) {
                                         Thread.currentThread().interrupt();
                                         throw new IllegalStateException(interruptedException);
                                     }
                                     super.onMessageReleased();
                                     releaseCompletedLatch.countDown();
                                 }

                                 @Override
                                 void recordFailure(Throwable throwable) {
                                     failureList.add(throwable);
                                     super.recordFailure(throwable);
                                 }
                             }) {
                    String messageGroup = messageType == MessageType.FIFO ? "group-a" : null;
                    SendReceipt receipt =
                            clientManagerProducer.send(
                                    new Message(TOPIC, new byte[]{1}, messageGroup));
                    ProcessQueueImpl processQueue =
                            new ProcessQueueImpl(consumer, receipt.getMessageQueue());
                    List<MessageView> messageViewList =
                            clientManager.receive(CONSUMER_GROUP, receipt.getMessageQueue(), 1, 10);
                    processQueue.cacheMessages(messageViewList);
                    MessageView messageView = messageViewList.get(0);
                    ListenableFuture<ConsumeResult> consumeResultFuture =
                            consumer.getConsumeService().consume(messageView);
                    ListenableFuture<Void> eraseFifoMessageFuture = null;
                    if (messageType == MessageType.FIFO) {
                        eraseFifoMessageFuture =
                                Futures.transformAsync(
                                        consumeResultFuture,
                                        result ->
                                                processQueue.eraseFifoMessage(messageView, result),
                                        MoreExecutors.directExecutor());
                    } else {
                        Futures.addCallback(
                                consumeResultFuture,
                                new FutureCallback<ConsumeResult>() {
                                    @Override
                                    public void onSuccess(ConsumeResult consumeResult) {
                                        processQueue.eraseMessage(messageView, consumeResult);
                                    }

                                    @Override
                                    public void onFailure(Throwable throwable) {
                                        failureList.add(throwable);
                                    }
                                },
                                MoreExecutors.directExecutor());
                    }
                    try {
                        allowBusinessResultLatch.countDown();
                        // 3. 业务已返回，但首次 Ack 响应未成功；缓存仍占用，业务不得重跑。
                        assertTrue(
                                "等待 Broker 保存确认超时",
                                acknowledgementStoredLatch.await(
                                        WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                        assertEquals(
                                ConsumeResult.SUCCESS,
                                consumeResultFuture.get(
                                        WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                        assertEquals(1, processQueue.getCachedMessageCount());
                        assertEquals(1, businessCallsAtomicInteger.get());
                        if (eraseFifoMessageFuture != null) {
                            assertFalse(eraseFifoMessageFuture.isDone());
                        }
                        // 4. 只重试 Ack；即使已扣除缓存，FIFO 仍等待释放通知返回。
                        allowResultRetryLatch.countDown();
                        assertTrue(
                                "等待缓存释放超时",
                                releaseEnteredLatch.await(
                                        WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                        assertEquals(2, acknowledgementsAtomicInteger.get());
                        assertEquals(1, businessCallsAtomicInteger.get());
                        assertEquals(0, processQueue.getCachedMessageCount());
                        assertEquals(0, processQueue.getCachedMessageBytes());
                        if (eraseFifoMessageFuture != null) {
                            assertFalse(eraseFifoMessageFuture.isDone());
                        }
                        // 5. 放行通知后，FIFO 的结果处理 Future 才结束；普通消息通过释放通知观测收尾。
                        allowReleaseCompletionLatch.countDown();
                        assertTrue(
                                "等待释放通知完成超时",
                                releaseCompletedLatch.await(
                                        WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                        if (eraseFifoMessageFuture != null) {
                            eraseFifoMessageFuture.get(
                                    WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);
                        }
                        assertEquals(1, failureList.size());
                        assertEquals(1, brokerController.getStoredMessageCount());
                        assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));
                    } finally {
                        allowBusinessResultLatch.countDown();
                        allowResultRetryLatch.countDown();
                        allowReleaseCompletionLatch.countDown();
                        processQueue.drop();
                    }
                }
            }
        }
    }

    /**
     * 普通消费允许同一队列的第二条先确认；两个工作线程不等于 FIFO。
     */
    @Test
    public void testSameQueueMessagesCanCompleteOutOfOrder() throws Exception {
        // 1. 同一队列按 first、second 顺序保存；第一条必须由测试线程放行才能返回。
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).queueCount(1).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore6 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore6)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .capacity(10)
                        .maxMessageBytes(1024)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            Producer producer = new ProducerImpl(brokerClientManager);
            SendReceipt sendReceipt1 = producer.send(new Message(TOPIC, new byte[]{1}));
            SendReceipt sendReceipt2 = producer.send(new Message(TOPIC, new byte[]{2}));
            CountDownLatch firstEnteredLatch = new CountDownLatch(1);
            CountDownLatch allowFirstLatch = new CountDownLatch(1);
            PushConsumer consumer =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            message -> {
                                if (message.getMessageId().equals(sendReceipt1.getMessageId())) {
                                    firstEnteredLatch.countDown();
                                    assertTrue(
                                            "等待第一条消息放行超时",
                                            allowFirstLatch.await(
                                                    WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                                }
                                return ConsumeResult.SUCCESS;
                            },
                            2,
                            2);
            try {
                // 2. 两个线程可各执行一条；第一条暂停时，第二条仍然完成并确认。
                consumer.start();
                assertTrue(
                        "等待信号 firstEntered 超时",
                        firstEnteredLatch.await(WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                assertTrue(
                        brokerController.awaitAcknowledged(
                                CONSUMER_GROUP, sendReceipt2, WAIT_TIMEOUT));
                assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, sendReceipt1));
                assertEquals(1, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));

                // 3. 放行第一条后，总计两条全部确认；没有用 sleep 猜测哪条先完成。
                allowFirstLatch.countDown();
                assertTrue(
                        brokerController.awaitAcknowledged(
                                CONSUMER_GROUP, sendReceipt1, WAIT_TIMEOUT));
            } finally {
                allowFirstLatch.countDown();
                consumer.close();
            }
        }
    }

    /**
     * 分别限制缓存条数和缓存字节数，正在执行的消息都占容量；确认并释放后才能继续领取。
     * <p>两个子场景独立建立 Broker 和消费者，避免一个容量限制掩盖另一个限制。
     * 字节场景还直接检查缓存核心接口，区分零字节正文与零条消息；这不是应用监听器手工确认的用法。
     */
    @Test
    public void testRunningMessagesCountTowardsCacheLimits() throws Exception {
        // 1. 只让条数先达到上限，检查执行中的任务仍计入缓存。
        {
            // 1.1. Broker 有两条，但客户端只能缓存一条；线程池虽有两线程，也不能多领。
            TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).queueCount(1).build();
            SubscriptionGroupConfig consumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(CONSUMER_GROUP)
                            .topic(TOPIC)
                            .build();
            DefaultMessageStore messageStore7 =
                    new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
            BrokerConfig brokerConfig =
                    BrokerConfig.builder()
                            .messageStore(messageStore7)
                            .topic(topicConfig)
                            .consumerGroup(consumerGroupConfig)
                            .capacity(10)
                            .maxMessageBytes(1024)
                            .build();

            try (BrokerController brokerController = new BrokerController(brokerConfig);
                 GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
                 ClientManager brokerClientManager =
                         BrokerGrpcUtils.createClientManager(
                                 Duration.ofSeconds(5),
                                 new InetSocketAddress(
                                         "127.0.0.1", brokerGrpcServer.getPort()))) {
                Producer producer = new ProducerImpl(brokerClientManager);
                SendReceipt sendReceipt1 = producer.send(new Message(TOPIC, new byte[]{1}));
                SendReceipt sendReceipt2 = producer.send(new Message(TOPIC, new byte[]{2}));
                CountDownLatch firstEnteredLatch = new CountDownLatch(1);
                CountDownLatch allowFirstLatch = new CountDownLatch(1);
                PushConsumer consumer =
                        new PushConsumerImpl(
                                brokerClientManager,
                                TOPIC,
                                CONSUMER_GROUP,
                                message -> {
                                    if (message.getMessageId()
                                            .equals(sendReceipt1.getMessageId())) {
                                        firstEnteredLatch.countDown();
                                        assertTrue(
                                                "等待第一条消息放行超时",
                                                allowFirstLatch.await(
                                                        WAIT_TIMEOUT.toNanos(),
                                                        TimeUnit.NANOSECONDS));
                                    } else {
                                        assertTrue(
                                                "第二条进入监听器时，第一条必须已确认",
                                                brokerController.isAcknowledged(
                                                        CONSUMER_GROUP, sendReceipt1));
                                    }
                                    return ConsumeResult.SUCCESS;
                                },
                                2,
                                1);
                try {
                    // 1.2. 第一条暂停：总共未确认 2 条，其中已领取 1 条、客户端缓存 1 条。
                    consumer.start();
                    assertTrue(
                            "等待信号 firstEntered 超时",
                            firstEnteredLatch.await(WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                    assertEquals(2, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
                    assertEquals(1, brokerController.getInFlightMessageCount(CONSUMER_GROUP));
                    assertEquals(1, consumer.getCachedMessageCount());

                    // 1.3. 确认释放容量并发出唤醒信号；没有新发送，第二条也必须继续被领取。
                    allowFirstLatch.countDown();
                    assertTrue(
                            brokerController.awaitAcknowledged(
                                    CONSUMER_GROUP, sendReceipt2, WAIT_TIMEOUT));
                    assertTrue(brokerController.isAcknowledged(CONSUMER_GROUP, sendReceipt1));
                } finally {
                    allowFirstLatch.countDown();
                    consumer.close();
                }
            }
        }

        // 2. 条数还有余量但字节已满，检查正文总量同样限制继续领取。
        {
            // 2.1. 每条 2 字节，缓存允许 8 条但只允许 2 字节，所以同时只能缓存一条。
            TopicConfig byteLimitedTopicConfig = TopicConfig.builder().topicName(TOPIC).build();
            SubscriptionGroupConfig byteLimitedConsumerGroupConfig =
                    SubscriptionGroupConfig.builder()
                            .groupName(CONSUMER_GROUP)
                            .topic(TOPIC)
                            .build();
            DefaultMessageStore messageStore8 =
                    new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
            BrokerConfig byteLimitedBrokerConfig =
                    BrokerConfig.builder()
                            .messageStore(messageStore8)
                            .topic(byteLimitedTopicConfig)
                            .consumerGroup(byteLimitedConsumerGroupConfig)
                            .maxMessageBytes(2)
                            .build();

            try (BrokerController brokerController1 =
                         new BrokerController(byteLimitedBrokerConfig);
                 GrpcServer brokerGrpcServer1 = new GrpcServer(brokerController1, 0).start();
                 ClientManager brokerClientManager1 =
                         BrokerGrpcUtils.createClientManager(
                                 Duration.ofSeconds(5),
                                 new InetSocketAddress(
                                         "127.0.0.1", brokerGrpcServer1.getPort()))) {
                SendReceipt sendReceipt1 =
                        brokerController1
                                .getSendMessageProcessor()
                                .sendMessage(new Message(TOPIC, new byte[]{1, 1}));
                SendReceipt sendReceipt2 =
                        brokerController1
                                .getSendMessageProcessor()
                                .sendMessage(new Message(TOPIC, new byte[]{2, 2}));
                CountDownLatch enteredLatch = new CountDownLatch(1);
                CountDownLatch releaseLatch = new CountDownLatch(1);
                ConsumerConfig consumerConfig =
                        ConsumerConfig.builder()
                                .cachedMessageCountPerQueue(8)
                                .cachedMessageBytesPerQueue(2)
                                .receiveBatchSize(1)
                                .build();

                PushConsumer consumer =
                        new PushConsumerImpl(
                                brokerClientManager1,
                                TOPIC,
                                CONSUMER_GROUP,
                                view -> {
                                    if (view.getMessage().getBody()[0] == 1) {
                                        enteredLatch.countDown();
                                        assertTrue(
                                                "等待放行信号超时",
                                                releaseLatch.await(
                                                        WAIT_TIMEOUT.toNanos(),
                                                        TimeUnit.NANOSECONDS));
                                    } else {
                                        assertTrue(
                                                brokerController1.isAcknowledged(
                                                        CONSUMER_GROUP, sendReceipt1));
                                    }
                                    return ConsumeResult.SUCCESS;
                                },
                                consumerConfig);
                try {
                    consumer.start();
                    assertTrue(
                            "等待消费者进入处理方法超时",
                            enteredLatch.await(WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                    assertEquals(1, consumer.getCachedMessageCount());
                    assertEquals(2, consumer.getCachedMessageBytes());
                    assertEquals(1, brokerController1.getInFlightMessageCount(CONSUMER_GROUP));

                    // 2.2. 释放第一条，确认后才能为第二条腾出字节容量。
                    releaseLatch.countDown();
                    assertTrue(
                            brokerController1.awaitAcknowledged(
                                    CONSUMER_GROUP, sendReceipt2, WAIT_TIMEOUT));
                    consumer.close();
                    assertEquals(0, consumer.getCachedMessageBytes());
                } finally {
                    releaseLatch.countDown();
                    consumer.close();
                }

                // 2.3. 直接检查缓存边界：连续调用由当前线程控制，不靠等待接收线程碰巧再次轮询。
                SendReceipt bufferedFirst =
                        brokerController1
                                .getSendMessageProcessor()
                                .sendMessage(new Message(TOPIC, new byte[]{3, 3}));
                SendReceipt emptyBody =
                        brokerController1
                                .getSendMessageProcessor()
                                .sendMessage(new Message(TOPIC, new byte[0]));
                SendReceipt bufferedSecond =
                        brokerController1
                                .getSendMessageProcessor()
                                .sendMessage(new Message(TOPIC, new byte[]{4, 4}));
                AtomicInteger completedAtomicInteger = new AtomicInteger();
                try (PushConsumerImpl consumer1 =
                             new PushConsumerImpl(
                                     brokerClientManager1,
                                     TOPIC,
                                     CONSUMER_GROUP,
                                     messageView -> ConsumeResult.SUCCESS,
                                     consumerConfig) {
                                 @Override
                                 protected void onMessageReleased() {
                                     completedAtomicInteger.incrementAndGet();
                                     super.onMessageReleased();
                                 }
                             }) {
                    ReceiptHandleManager receiptHandleManager = consumer1.getReceiptHandleManager();
                    ProcessQueueImpl processQueue =
                            new ProcessQueueImpl(consumer1, bufferedFirst.getMessageQueue());
                    try {
                        // 此处直接控制领取和 cacheMessages，观察缓存数据，不启动自动消费。
                        List<MessageView> messageViewList =
                                brokerClientManager1.receive(
                                        CONSUMER_GROUP,
                                        bufferedFirst.getMessageQueue(),
                                        1,
                                        consumerConfig.getCachedMessageBytesPerQueue());
                        processQueue.cacheMessages(messageViewList);
                        MessageView buffered = messageViewList.get(0);
                        assertEquals(bufferedFirst.getMessageId(), buffered.getMessageId());
                        assertEquals(2, processQueue.getCachedMessageBytes());
                        assertEquals(1, processQueue.getCachedMessageCount());

                        // 零字节正文不额外占额度；非空正文仍须等待字节容量恢复。
                        List<MessageView> messageViewList1 =
                                brokerClientManager1.receive(
                                        CONSUMER_GROUP,
                                        bufferedFirst.getMessageQueue(),
                                        1,
                                        consumerConfig.getCachedMessageBytesPerQueue()
                                                - processQueue.getCachedMessageBytes());
                        processQueue.cacheMessages(messageViewList1);
                        MessageView empty = messageViewList1.get(0);
                        assertEquals(emptyBody.getMessageId(), empty.getMessageId());
                        assertEquals(2, processQueue.getCachedMessageBytes());
                        assertEquals(2, processQueue.getCachedMessageCount());
                        assertTrue(
                                brokerClientManager1
                                        .receive(
                                                CONSUMER_GROUP,
                                                bufferedFirst.getMessageQueue(),
                                                1,
                                                consumerConfig.getCachedMessageBytesPerQueue()
                                                        - processQueue.getCachedMessageBytes())
                                        .isEmpty());
                        assertEquals(2, brokerController1.getInFlightMessageCount(CONSUMER_GROUP));
                        brokerClientManager1.acknowledge(
                                CONSUMER_GROUP,
                                receiptHandleManager.getReceiptHandle(buffered.getReceiptHandle()));
                        processQueue.evictCache(buffered);

                        // 确认并移除后，字节额度恢复，下一条才能登记到缓存。
                        List<MessageView> messageViewList2 =
                                brokerClientManager1.receive(
                                        CONSUMER_GROUP,
                                        bufferedFirst.getMessageQueue(),
                                        1,
                                        consumerConfig.getCachedMessageBytesPerQueue()
                                                - processQueue.getCachedMessageBytes());
                        processQueue.cacheMessages(messageViewList2);
                        MessageView nextMessageView = messageViewList2.get(0);
                        assertEquals(bufferedSecond.getMessageId(), nextMessageView.getMessageId());
                        brokerClientManager1.acknowledge(
                                CONSUMER_GROUP,
                                receiptHandleManager.getReceiptHandle(empty.getReceiptHandle()));
                        processQueue.evictCache(empty);
                        brokerClientManager1.acknowledge(
                                CONSUMER_GROUP,
                                receiptHandleManager.getReceiptHandle(
                                        nextMessageView.getReceiptHandle()));
                        processQueue.evictCache(nextMessageView);
                        assertEquals(3, completedAtomicInteger.get());
                        assertEquals(0, processQueue.getCachedMessageCount());
                        assertEquals(0, processQueue.getCachedMessageBytes());
                    } finally {
                        processQueue.drop();
                    }
                }
            }
        }
    }

    /**
     * 每次只发送一条，等确认后再发下一条，验证发送和释放缓存的通知不会遗漏。
     */
    @Test
    public void testMessagesSentAfterStartAreEventuallyAcknowledged() throws Exception {
        // 1. 空 Broker 上先启动消费者；每队列只缓存一条，让接收反复遇到空队列或满缓存。
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).queueCount(1).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore9 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore9)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .capacity(30)
                        .maxMessageBytes(10)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            Producer producer = new ProducerImpl(brokerClientManager);
            try (PushConsumer consumer =
                         new PushConsumerImpl(
                                 brokerClientManager,
                                 TOPIC,
                                 CONSUMER_GROUP,
                                 message -> ConsumeResult.SUCCESS,
                                 1,
                                 1)) {
                consumer.start();

                // 2. 连续执行 30 次“发送一条 → 等它确认”；每轮都由具体确认结果推进。
                for (int messageIndex = 0; messageIndex < 30; messageIndex++) {
                    SendReceipt receipt =
                            producer.send(new Message(TOPIC, new byte[]{(byte) messageIndex}));
                    assertTrue(
                            brokerController.awaitAcknowledged(
                                    CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
                }
                consumer.close();
                assertEquals(30, brokerController.getStoredMessageCount());
                assertEquals(0, consumer.getCachedMessageCount());
            }
        }
    }

    /**
     * 两个生产线程同时发送，接收与消费同时进行；检查不丢失、不重复和最终缓存清空。
     */
    @Test
    public void testConcurrentProducersAndConsumers() throws Exception {
        // 1. 两个生产线程各发送 20 条，总计 40 条；Broker 两队列，每队列最多缓存 3 条。
        TopicConfig twoQueueTopicConfig =
                TopicConfig.builder().topicName(TOPIC).queueCount(2).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore10 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore10)
                        .topic(twoQueueTopicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .capacity(40)
                        .maxMessageBytes(10)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            Producer producer = new ProducerImpl(brokerClientManager);
            Set<String> consumedMessageIdSet = ConcurrentHashMap.newKeySet();
            CountDownLatch startSendingLatch = new CountDownLatch(1);
            ExecutorService producerExecutor = Executors.newFixedThreadPool(2);
            try (PushConsumer consumer =
                         new PushConsumerImpl(
                                 brokerClientManager,
                                 TOPIC,
                                 CONSUMER_GROUP,
                                 message -> {
                                     assertTrue(
                                             "同一投递不能重复执行",
                                             consumedMessageIdSet.add(message.getMessageId()));
                                     return ConsumeResult.SUCCESS;
                                 },
                                 4,
                                 3)) {
                consumer.start();
                List<Future<List<SendReceipt>>> sendFutureList = new ArrayList<>();
                for (int producerIndex = 0; producerIndex < 2; producerIndex++) {
                    sendFutureList.add(
                            producerExecutor.submit(
                                    () -> {
                                        assertTrue(
                                                "等待生产者开始发送超时",
                                                startSendingLatch.await(
                                                        WAIT_TIMEOUT.toNanos(),
                                                        TimeUnit.NANOSECONDS));
                                        List<SendReceipt> sendReceiptList = new ArrayList<>();
                                        for (int messageIndex = 0;
                                             messageIndex < 20;
                                             messageIndex++) {
                                            sendReceiptList.add(
                                                    producer.send(
                                                            new Message(
                                                                    TOPIC,
                                                                    new byte[]{
                                                                            (byte) messageIndex
                                                                    })));
                                        }
                                        return sendReceiptList;
                                    }));
                }

                // 2. 一起放行生产线程；等待每条具体消息确认，不依靠瞬间空队列判断全部完成。
                startSendingLatch.countDown();
                for (Future<List<SendReceipt>> send : sendFutureList) {
                    for (SendReceipt receipt : send.get(5, TimeUnit.SECONDS)) {
                        assertTrue(
                                brokerController.awaitAcknowledged(
                                        CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
                    }
                }

                // 3. 等消费任务退出后再观察客户端缓存，40 条均保留原文且已经确认。
                consumer.close();
                assertEquals(40, consumedMessageIdSet.size());
                assertEquals(40, brokerController.getStoredMessageCount());
                assertEquals(0, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
                assertEquals(0, consumer.getCachedMessageCount());
            } finally {
                startSendingLatch.countDown();
                producerExecutor.shutdownNow();
                assertTrue(producerExecutor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    // ==================== 消费失败 ====================

    /**
     * 返回 FAILURE 后交回 Broker 等待重投，不能把移除客户端缓存当作成功确认。
     */
    @Test
    public void testFailureKeepsMessageUnacknowledged() throws Exception {
        // 1. 用可控时钟固定在失败后的等待期，普通失败不会立刻重新执行。
        AtomicLong clockAtomicLong = new AtomicLong();
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore11 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore11)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, clockAtomicLong::get);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt receipt =
                    new ProducerImpl(brokerClientManager).send(new Message(TOPIC, new byte[]{1}));
            try (PushConsumer consumer =
                         new PushConsumerImpl(
                                 brokerClientManager,
                                 TOPIC,
                                 CONSUMER_GROUP,
                                 message -> ConsumeResult.FAILURE,
                                 1,
                                 1)) {
                consumer.start();
                assertTrue(
                        consumer.awaitFailure(WAIT_TIMEOUT)
                                .getCause()
                                .getMessage()
                                .contains("FAILURE"));

                // 2. 关闭等待失败结果交回 Broker；释放缓存不代表确认消息。
                consumer.close();
                assertTrue(consumer.isTerminated());
                assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));
                assertEquals(1, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
                // SDK 已离开本次消费；Broker 仍保留调整后的领取状态，等待重试期限到达。
                assertEquals(1, brokerController.getInFlightMessageCount(CONSUMER_GROUP));
                assertEquals(0, consumer.getCachedMessageCount());
            }
        }
    }

    /**
     * 工作线程里的断言失败也必须传回测试线程，否则测试可能错误地通过。
     */
    @Test
    public void testListenerErrorIsReportedToCaller() throws Exception {
        // 1. 人为抛出确定的 AssertionError，检查保存的是原始错误对象。
        AtomicLong clockAtomicLong = new AtomicLong();
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore12 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore12)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .build();

        try (BrokerController brokerController =
                     new BrokerController(brokerConfig, clockAtomicLong::get);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            new ProducerImpl(brokerClientManager).send(new Message(TOPIC, new byte[]{1}));
            AssertionError expectedAssertionError = new AssertionError("listener assertion");
            PushConsumer consumer =
                    new PushConsumerImpl(
                            brokerClientManager,
                            TOPIC,
                            CONSUMER_GROUP,
                            message -> {
                                throw expectedAssertionError;
                            },
                            1,
                            1);
            try {
                consumer.start();
                assertSame(expectedAssertionError, consumer.awaitFailure(WAIT_TIMEOUT).getCause());

                // 2. 业务异常按失败处理，保留原始诊断；关闭不把它再当基础设施故障抛出。
                consumer.close();
                assertTrue(consumer.isTerminated());
                assertEquals(1, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
            } finally {
                consumer.close();
            }
        }
    }

    // ==================== 输入、正文容量与死信容量 ====================

    /**
     * 原消息容量、死信容量和关闭状态都有明确拒绝行为。
     */
    @Test
    public void testRetentionDeadLetterCapacityAndCloseValidation() throws Exception {
        // 1. 保留正文总容量为 2 字节；确认后仍保存，不能通过 ack 绕过保存上限。
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore13 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig limitedBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore13)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxMessageBytes(2)
                        .maxStoredBytes(2)
                        .build();

        BrokerController limitedBrokerController = new BrokerController(limitedBrokerConfig);
        SendReceipt savedSendReceipt =
                limitedBrokerController
                        .getSendMessageProcessor()
                        .sendMessage(new Message(TOPIC, new byte[]{1, 2}));
        ReceiptHandle receiptHandle =
                limitedBrokerController
                        .getPopMessageProcessor()
                        .receiveMessage(CONSUMER_GROUP, savedSendReceipt.getMessageQueue(), 1)
                        .get(0)
                        .getReceiptHandle();
        limitedBrokerController.getAckMessageProcessor().ackMessage(CONSUMER_GROUP, receiptHandle);
        assertThrows(
                IllegalStateException.class,
                () ->
                        limitedBrokerController
                                .getSendMessageProcessor()
                                .sendMessage(new Message(TOPIC, new byte[]{3})));
        limitedBrokerController.close();
        assertThrows(
                IllegalStateException.class,
                () -> limitedBrokerController.readStoredMessage(savedSendReceipt));

        // 2. 死信容量只有 1；第二条转死信失败时原记录保持未确认。

        DefaultMessageStore messageStore14 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore14)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .maxAttempts(1)
                        .deadLetterCapacity(1)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig, () -> 0L);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            SendReceipt sendReceipt1 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{1}));
            SendReceipt sendReceipt2 =
                    brokerController
                            .getSendMessageProcessor()
                            .sendMessage(new Message(TOPIC, new byte[]{2}));
            List<MessageView> batchMessageViewList =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 2);
            brokerController
                    .getSendMessageProcessor()
                    .forwardMessageToDeadLetterQueue(
                            CONSUMER_GROUP,
                            batchMessageViewList.get(0).getReceiptHandle(),
                            brokerController.getConfig().getMaxAttempts(),
                            "失败");
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(CONSUMER_GROUP, batchMessageViewList.get(0).getReceiptHandle());
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            brokerController
                                    .getSendMessageProcessor()
                                    .forwardMessageToDeadLetterQueue(
                                            CONSUMER_GROUP,
                                            batchMessageViewList.get(1).getReceiptHandle(),
                                            brokerController.getConfig().getMaxAttempts(),
                                            "失败"));
            assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, sendReceipt2));

            // 3. 批次和字节配置提前校验，避免运行时永久无法接收。
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            brokerController
                                    .getPopMessageProcessor()
                                    .receiveMessage(
                                            CONSUMER_GROUP, sendReceipt1.getMessageQueue(), 65));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        ConsumerConfig consumerConfig =
                                ConsumerConfig.builder().receiveBatchSize(65).build();
                        new PushConsumerImpl(
                                brokerClientManager,
                                TOPIC,
                                CONSUMER_GROUP,
                                view -> ConsumeResult.SUCCESS,
                                consumerConfig);
                    });
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        ConsumerConfig consumerConfig =
                                ConsumerConfig.builder().cachedMessageBytesPerQueue(1).build();
                        new PushConsumerImpl(
                                brokerClientManager,
                                TOPIC,
                                CONSUMER_GROUP,
                                view -> ConsumeResult.SUCCESS,
                                consumerConfig);
                    });
        }
    }

    /**
     * 错误参数、正文超限和保存容量耗尽均显式失败，不能部分写入后才报错。
     */
    @Test
    public void testInvalidInputDoesNotChangeStoredMessages() throws Exception {
        // 1. 构造时拒绝无效主题、正文、队列数和线程数。
        assertThrows(IllegalArgumentException.class, () -> new Message(" ", new byte[0]));
        assertThrows(NullPointerException.class, () -> new Message(TOPIC, null));
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    TopicConfig zeroQueueTopicConfig =
                            TopicConfig.builder().topicName(TOPIC).queueCount(0).build();
                    SubscriptionGroupConfig consumerGroupConfig =
                            SubscriptionGroupConfig.builder()
                                    .groupName(CONSUMER_GROUP)
                                    .topic(TOPIC)
                                    .build();
                    DefaultMessageStore messageStore15 =
                            new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
                    BrokerConfig brokerConfig =
                            BrokerConfig.builder()
                                    .messageStore(messageStore15)
                                    .topic(zeroQueueTopicConfig)
                                    .consumerGroup(consumerGroupConfig)
                                    .capacity(1)
                                    .maxMessageBytes(2)
                                    .build();
                    new BrokerController(brokerConfig);
                });
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).queueCount(1).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore16 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore16)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .capacity(1)
                        .maxMessageBytes(2)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer brokerGrpcServer = new GrpcServer(brokerController, 0).start();
             ClientManager brokerClientManager =
                     BrokerGrpcUtils.createClientManager(
                             Duration.ofSeconds(5),
                             new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort()))) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            new PushConsumerImpl(
                                    brokerClientManager,
                                    TOPIC,
                                    CONSUMER_GROUP,
                                    message -> ConsumeResult.SUCCESS,
                                    0,
                                    1));
            Producer producer = new ProducerImpl(brokerClientManager);

            // 2. 正文最多 2 字节，错误主题或 3 字节消息都不占容量。
            assertThrows(
                    IllegalArgumentException.class,
                    () -> producer.send(new Message(OTHER_TOPIC, new byte[1])));
            assertThrows(
                    BadRequestException.class,
                    () -> producer.send(new Message(TOPIC, new byte[3])));
            assertEquals(0, brokerController.getStoredMessageCount());

            // 3. 保存上限只有 1 条；确认仍保留原文，所以确认后也不能突破这个保留上限。
            SendReceipt receipt = producer.send(new Message(TOPIC, new byte[2]));
            MessageView delivery =
                    brokerController
                            .getPopMessageProcessor()
                            .receiveMessage(CONSUMER_GROUP, receipt.getMessageQueue(), 1)
                            .get(0);
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(CONSUMER_GROUP, delivery.getReceiptHandle());
            assertThrows(
                    InternalErrorException.class,
                    () -> producer.send(new Message(TOPIC, new byte[1])));
            assertEquals(1, brokerController.getStoredMessageCount());
            assertEquals(0, brokerController.getUnacknowledgedMessageCount(CONSUMER_GROUP));
        }
    }
}
