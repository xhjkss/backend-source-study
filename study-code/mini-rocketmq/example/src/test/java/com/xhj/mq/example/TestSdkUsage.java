package com.xhj.mq.example;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.ClientManagerImpl;
import com.xhj.mq.client.java.impl.consumer.ConsumeService;
import com.xhj.mq.client.java.impl.consumer.ConsumeTask;
import com.xhj.mq.client.java.impl.consumer.ProcessQueue;
import com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl;
import com.xhj.mq.client.java.impl.consumer.PushConsumerImpl;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.client.java.rpc.RpcClientImpl;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.ConsumerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.example.broker.BrokerExample;
import com.xhj.mq.example.consumer.PushConsumerExample;
import com.xhj.mq.example.producer.ProducerNormalMessageExample;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.StoreTestUtils;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * TestSdkUsage
 *
 * @author XJks
 * @description 从应用使用 SDK 的角度验证发送和消费；同一 JVM 内手动组装三个角色，仍通过真实 TCP 通信。
 * <p>独立入口分别是 {@link BrokerExample}、{@link ProducerNormalMessageExample} 和 {@link PushConsumerExample}。
 * 本测试在同一个方法中使用相同的 Broker 和 SDK API，便于一起调试三条链路。
 */
public class TestSdkUsage {
    /**
     * 每个用例独立的真实磁盘目录，由 JUnit 清理。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 此例消息的主题，生产者、订阅与消费者保持一致。
     */
    private static final String TOPIC = "notifications";

    /**
     * 本例使用的消费进度身份，与每个消费者实例编号不同。
     */
    private static final String CONSUMER_GROUP = "notification-printer";

    /**
     * 事件与确认等待的上限，不是消息必须耗费的处理时间。
     */
    private static final Duration WAIT = Duration.ofSeconds(10);

    /**
     * 应用构造消息、SDK 调用业务处理器，随后自动确认；应用不手动解析领取凭据或调用 Ack。
     * <p>整体入口：{@link GrpcServer#start()} 启动服务；{@link PushConsumer#start()} 启动消费；
     * {@link Producer#send(Message)} 发布文本。
     * <p>发送链：{@link Producer#send(Message)} → {@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send(Message)} →
     * {@link com.xhj.mq.client.java.rpc.RpcClientImpl#sendMessage} → {@link GrpcMessagingApplication#sendMessage} →
     * {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage(Message)}。
     * <p>领取调用链：{@link PushConsumer#start()} 启动接收线程 → {@link ProcessQueue#receiveMessage()} →
     * {@link ClientManager#receive(String, com.xhj.mq.model.message.MessageQueue, int, long)} →
     * {@link RpcClientImpl#receiveMessage} →
     * {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}。
     * <p>领取返回后，ProcessQueueImpl 登记缓存与凭据，再由
     * {@link ConsumeService#consume(MessageView)} 创建并提交任务；工作线程在 {@link ConsumeTask#call()} 中调用
     * {@link MessageListener#consume(MessageView)}，本测试的监听器记录收到的正文和执行线程。
     * <p>确认链：监听器返回 SUCCESS → {@link ProcessQueueImpl#eraseMessage} →
     * {@link PushConsumerImpl#ackMessage(MessageView)} 在工作线程发起请求，从 {@link com.xhj.mq.client.java.impl.consumer.ReceiptHandleManager#getReceiptHandle(ReceiptHandle)} 取得当前凭据 →
     * {@link ClientManager#acknowledge(String, ReceiptHandle)} →
     * {@link RpcClientImpl#ackMessage} → {@link GrpcMessagingApplication#ackMessage} →
     * {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}。{@link ProcessQueueImpl#eraseMessage} 等待结果请求后调用 {@link ProcessQueue#evictCache(MessageView)} 释放缓存；业务 Future 本身不包含确认。
     * <p>Broker 状态查询只用于测试断言；应用监听器只处理正文并返回结果。
     */
    @Test(timeout = 60_000)
    public void testProducerAndConsumerUseSdkAcrossIndependentConnections() throws Exception {
        // 1. 服务端定义主题与订阅；本例不使用框架内部的缓存、投递状态或凭据管理器组装业务。
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).queueCount(1).build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .brokerName("usage-broker")
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .build();
        ConsumerConfig consumerConfig =
                ConsumerConfig.builder().consumeWorkerThreadCount(2).build();

        // 2. 应用提供业务处理器；额外的信号与结果集合只用于本次测试观察。
        List<String> textList = List.of("hello", "world", "SDK 使用示例");
        CountDownLatch messageHandledLatch = new CountDownLatch(textList.size());
        List<String> receivedTextList = new CopyOnWriteArrayList<>();
        List<String> businessThreadNameList = new CopyOnWriteArrayList<>();
        MessageListener messageListener =
                message -> {
                    receivedTextList.add(
                            new String(message.getMessage().getBody(), StandardCharsets.UTF_8));
                    businessThreadNameList.add(Thread.currentThread().getName());
                    messageHandledLatch.countDown();
                    return ConsumeResult.SUCCESS;
                };

        // 3. 直接启动 Broker 的网络服务，再为生产者和消费者分别创建 SDK 连接。
        try (BrokerController brokerController = new BrokerController(brokerConfig);
             GrpcServer grpcServer = new GrpcServer(brokerController, 0).start()) {
            String host = "127.0.0.1";
            int port = grpcServer.getPort();
            Duration rpcTimeout = Duration.ofSeconds(3);
            try (ClientManager producerClientManager =
                         new ClientManagerImpl(
                                 List.of(new RpcClientImpl(host, port, rpcTimeout)));
                 ClientManager consumerClientManager =
                         new ClientManagerImpl(
                                 List.of(new RpcClientImpl(host, port, rpcTimeout)));
                 PushConsumer consumer =
                         new PushConsumerImpl(
                                 consumerClientManager,
                                 TOPIC,
                                 CONSUMER_GROUP,
                                 messageListener,
                                 consumerConfig)) {
                consumer.start();
                Producer producer = new ProducerImpl(producerClientManager);

                // 4. 应用决定正文编码，直接把 Message 交给 Producer.send。
                List<SendReceipt> sendReceiptList = new ArrayList<>();
                for (String text : textList) {
                    byte[] body = text.getBytes(StandardCharsets.UTF_8);
                    Message message = new Message(TOPIC, body);
                    sendReceiptList.add(producer.send(message));
                }

                // 5. 监听器返回不等于 Ack 已完成；分别等待业务事件与 Broker 接受确认。
                assertTrue(
                        "业务监听器未在期限内处理全部文本",
                        messageHandledLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
                for (SendReceipt receipt : sendReceiptList) {
                    assertTrue(brokerController.awaitAcknowledged(CONSUMER_GROUP, receipt, WAIT));
                }
                assertEquals(textList.size(), receivedTextList.size());
                assertEquals(Set.copyOf(textList), Set.copyOf(receivedTextList));
                assertTrue(
                        businessThreadNameList.stream()
                                .allMatch(name -> name.startsWith("mq-consume-worker-")));
            }
        }
    }
}
