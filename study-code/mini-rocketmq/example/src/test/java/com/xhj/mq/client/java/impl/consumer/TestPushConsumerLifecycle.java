package com.xhj.mq.client.java.impl.consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.BrokerGrpcUtils;
import com.xhj.mq.support.StoreTestUtils;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 验证 {@link PushConsumer} 的启动、关闭超时及从监听器关闭自身的边界。
 * {@link #setUp()} 为每个测试创建空的 Broker 和真实 RPC 连接；每条用例自己编排消费者行为。
 */
public class TestPushConsumerLifecycle {
    /**
     * 每个用例独立的真实磁盘目录，由 JUnit 清理。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 三个用例共同使用的普通 Topic。
     */
    private static final String TOPIC = "events";

    /**
     * 消费者在 Broker 登记和确认时使用的消费组。
     */
    private static final String CONSUMER_GROUP = "search";

    /**
     * RPC 和并发等待的上限。
     */
    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);

    /**
     * 当前用例的 Broker，用于观察确认和登记状态。
     */
    private BrokerController brokerController;

    /**
     * 当前 Broker 的 gRPC 服务端，端口由系统分配。
     */
    private GrpcServer brokerGrpcServer;

    /**
     * 当前用例的客户端，生产者和消费者经此发起 RPC。
     */
    private ClientManager brokerClientManager;

    // ==================== 每个用例的网络环境 ====================

    /**
     * JUnit 在每个用例之前创建同样配置的环境；不在这里发消息或启动消费者。
     */
    @Before
    public void setUp() throws IOException {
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
                        .capacity(1)
                        .maxMessageBytes(10)
                        .build();

        brokerController = new BrokerController(brokerConfig);
        brokerGrpcServer = new GrpcServer(brokerController, 0).start();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", brokerGrpcServer.getPort());
        brokerClientManager = BrokerGrpcUtils.createClientManager(WAIT_TIMEOUT, address);
    }

    /**
     * 用例先关闭自己的消费者，再由 JUnit 释放客户端、服务端和 Broker。
     */
    @After
    public void tearDown() throws Exception {
        try (BrokerController currentBrokerController = brokerController;
             GrpcServer currentGrpcServer = brokerGrpcServer;
             ClientManager currentClientManager = brokerClientManager) {
            // 按声明的逆序关闭；setUp 提前失败时，尚未创建的资源为 null，会自动跳过。
        }
    }

    // ==================== 启动与关闭 ====================

    /**
     * 未启动可关闭，重复启动被拒绝；同一 Broker 允许多个独立后台消费者。
     */
    @Test
    public void testConsumerLifecycleAndIndependentRegistration() throws Exception {
        // 1. 未启动即关闭不产生线程，也不能随后启动。
        PushConsumer unused =
                new PushConsumerImpl(
                        brokerClientManager,
                        TOPIC,
                        CONSUMER_GROUP,
                        message -> ConsumeResult.SUCCESS,
                        1,
                        1);
        unused.close();
        assertTrue(unused.isTerminated());
        assertThrows(IllegalStateException.class, unused::start);

        // 2. 无消息时关闭必须唤醒接收线程；注销一个实例不影响另一个实例。
        try (PushConsumer pushConsumer1 =
                     new PushConsumerImpl(
                             brokerClientManager,
                             TOPIC,
                             CONSUMER_GROUP,
                             message -> ConsumeResult.SUCCESS,
                             1,
                             1);
             PushConsumer pushConsumer2 =
                     new PushConsumerImpl(
                             brokerClientManager,
                             TOPIC,
                             CONSUMER_GROUP,
                             message -> ConsumeResult.SUCCESS,
                             1,
                             1)) {
            pushConsumer1.start();
            assertThrows(IllegalStateException.class, pushConsumer1::start);
            pushConsumer2.start();
            assertEquals(2, brokerController.getRegisteredConsumerCount(CONSUMER_GROUP));
            pushConsumer1.close();
            assertEquals(1, brokerController.getRegisteredConsumerCount(CONSUMER_GROUP));
            pushConsumer2.close();
            assertTrue(pushConsumer1.isTerminated());
            assertTrue(pushConsumer2.isTerminated());
        }
    }

    /**
     * 业务忽略中断时，关闭超时不能谎报线程已经停止；放行业务后可以再次关闭。
     */
    @Test
    public void testCloseTimeoutDoesNotClaimTermination() throws Exception {
        // 1. 让监听器保持阻塞，并记录关闭超时发来的中断；所有等待仍有测试上限。
        SendReceipt receipt =
                new ProducerImpl(brokerClientManager).send(new Message(TOPIC, new byte[]{1}));
        CountDownLatch listenerEnteredLatch = new CountDownLatch(1);
        CountDownLatch interruptedLatch = new CountDownLatch(1);
        CountDownLatch allowSuccessLatch = new CountDownLatch(1);
        PushConsumer consumer =
                new PushConsumerImpl(
                        brokerClientManager,
                        TOPIC,
                        CONSUMER_GROUP,
                        message -> {
                            listenerEnteredLatch.countDown();
                            try {
                                assertTrue(
                                        "等待允许处理成功的信号超时",
                                        allowSuccessLatch.await(
                                                WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                            } catch (InterruptedException interruptedException) {
                                interruptedLatch.countDown();
                                assertTrue(
                                        "等待允许处理成功的信号超时",
                                        allowSuccessLatch.await(
                                                WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
                            }
                            return ConsumeResult.SUCCESS;
                        },
                        1,
                        1);
        try {
            consumer.start();
            assertTrue(
                    "等待监听器进入超时",
                    listenerEnteredLatch.await(WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));

            // 2. 监听器不可能自行返回，因此超时由条件保证，而不是赌线程运行速度。
            assertThrows(IllegalStateException.class, () -> consumer.close(Duration.ofMillis(20)));
            assertTrue(
                    "等待信号 interrupted 超时",
                    interruptedLatch.await(WAIT_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS));
            assertFalse(consumer.isTerminated());
            assertFalse(brokerController.isAcknowledged(CONSUMER_GROUP, receipt));

            // 3. 本例业务忽略中断后成功，仍可正常确认；再次关闭必须等到真实退出。
            allowSuccessLatch.countDown();
            assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
            consumer.close();
            assertTrue(consumer.isTerminated());
        } finally {
            allowSuccessLatch.countDown();
            consumer.close();
        }
    }

    /**
     * 监听器由消费者线程执行；从监听器关闭自身必须报错，不能等待自己退出。
     */
    @Test
    public void testListenerCannotCloseItsOwnConsumer() throws Exception {
        // 1. 回调需要取得构造完成的消费者，因此用引用传入；没有额外的业务状态。
        SendReceipt receipt =
                new ProducerImpl(brokerClientManager).send(new Message(TOPIC, new byte[]{1}));
        AtomicReference<PushConsumer> consumerAtomicReference = new AtomicReference<>();
        try (PushConsumer consumer =
                     new PushConsumerImpl(
                             brokerClientManager,
                             TOPIC,
                             CONSUMER_GROUP,
                             message -> {
                                 assertThrows(
                                         IllegalStateException.class,
                                         () -> consumerAtomicReference.get().close());
                                 return ConsumeResult.SUCCESS;
                             },
                             1,
                             1)) {
            consumerAtomicReference.set(consumer);

            // 2. 错误的关闭请求被拒绝，但不破坏正在执行的消费，主线程仍能等到确认。
            consumer.start();
            assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT_TIMEOUT));
        }
    }
}
