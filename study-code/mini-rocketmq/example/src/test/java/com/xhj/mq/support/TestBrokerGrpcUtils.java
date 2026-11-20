package com.xhj.mq.support;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * TestBrokerGrpcUtils
 *
 * @author XJks
 * @description 验证客户端创建的地址、实例独立性、时钟与非法输入，服务端生命周期始终由用例控制。
 */
public class TestBrokerGrpcUtils {
    /**
     * 每个用例独立的真实磁盘目录，由 JUnit 清理。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 两个 Broker 提供同一个普通 Topic，客户端在两个地址之间选择发送目标。
     */
    private static final String TOPIC = "events";

    /**
     * 测试中单次 RPC 的等待上限。
     */
    private static final Duration RPC_TIMEOUT = Duration.ofSeconds(5);

    /**
     * 不同管理器各自管理连接，其中一个使用调用方显式传入的时钟。
     */
    @Test(timeout = 30_000)
    public void testIndependentManagersUseConfiguredBrokerAddresses() throws Exception {
        // 1. 两个服务端地址不同，但 Topic 相同；不让工具替用例启动或缓存它们。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig firstBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .brokerName("first")
                        .topic(topicConfig)
                        .build();
        DefaultMessageStore messageStore2 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig secondBrokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore2)
                        .brokerName("second")
                        .topic(topicConfig)
                        .build();

        AtomicLong clockAtomicLong = new AtomicLong(100L);
        try (BrokerController brokerController1 = new BrokerController(firstBrokerConfig);
             BrokerController brokerController2 = new BrokerController(secondBrokerConfig);
             GrpcServer grpcServer1 = new GrpcServer(brokerController1, 0).start();
             GrpcServer grpcServer2 = new GrpcServer(brokerController2, 0).start();
             ClientManager clientManager1 =
                     BrokerGrpcUtils.createClientManager(
                             RPC_TIMEOUT,
                             clockAtomicLong::get,
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()));
             ClientManager clientManager2 =
                     BrokerGrpcUtils.createClientManager(
                             RPC_TIMEOUT,
                             new InetSocketAddress("127.0.0.1", grpcServer1.getPort()),
                             new InetSocketAddress("127.0.0.1", grpcServer2.getPort()))) {
            Producer clientManager1Producer = new ProducerImpl(clientManager1);
            Producer clientManager2Producer = new ProducerImpl(clientManager2);
            assertNotSame(clientManager1, clientManager2);
            assertEquals(100L, clientManager1.nanoTime());
            clockAtomicLong.set(200L);
            assertEquals(200L, clientManager1.nanoTime());

            // 2. 一个管理器的两次发送轮询到不同节点，正文各保存一次。
            SendReceipt sendReceipt1 =
                    clientManager1Producer.send(
                            new Message(TOPIC, "first".getBytes(StandardCharsets.UTF_8)));
            SendReceipt sendReceipt2 =
                    clientManager1Producer.send(
                            new Message(TOPIC, "second".getBytes(StandardCharsets.UTF_8)));
            assertNotEquals(
                    sendReceipt1.getMessageQueue().getBrokerName(),
                    sendReceipt2.getMessageQueue().getBrokerName());
            assertEquals(1, brokerController1.getStoredMessageCount());
            assertEquals(1, brokerController2.getStoredMessageCount());

            // 3. 提前关闭第一个管理器后，第二个仍能发送，资源不在工具中共享。
            clientManager1.close();
            clientManager2Producer.send(
                    new Message(TOPIC, "third".getBytes(StandardCharsets.UTF_8)));
            assertEquals(
                    3,
                    brokerController1.getStoredMessageCount()
                            + brokerController2.getStoredMessageCount());
        }
    }

    /**
     * 无地址、空时钟、非法端口及重复地址均保持明确的失败结果。
     */
    @Test(timeout = 15_000)
    public void testInvalidCreationInputsAreRejected() throws Exception {
        // 1. 无法形成有效客户端的输入，在创建或组装阶段明确拒绝。
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 1);
        assertThrows(
                IllegalArgumentException.class,
                () -> BrokerGrpcUtils.createClientManager(RPC_TIMEOUT));
        assertThrows(
                NullPointerException.class,
                () ->
                        BrokerGrpcUtils.createClientManager(
                                RPC_TIMEOUT, (LongSupplier) null, address));

        // 2. 第二个客户端的输入失败，及全部创建后管理器拒绝重复地址，是两种回收路径。
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        BrokerGrpcUtils.createClientManager(
                                RPC_TIMEOUT, address, new InetSocketAddress("127.0.0.1", 0)));
        IllegalArgumentException duplicateIllegalArgumentException =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> BrokerGrpcUtils.createClientManager(RPC_TIMEOUT, address, address));
        assertTrue(duplicateIllegalArgumentException.getMessage().contains("相同地址"));
    }
}
