package com.xhj.mq.example.consumer;

import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.ClientManagerImpl;
import com.xhj.mq.client.java.impl.consumer.PushConsumerImpl;
import com.xhj.mq.client.java.rpc.RpcClientImpl;
import com.xhj.mq.config.ConsumerConfig;
import com.xhj.mq.example.broker.BrokerExample;

import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.List;

/**
 * PushConsumerExample
 *
 * @author XJks
 * @description 独立的消费者应用入口：选择 Topic、组及业务监听器，启动 SDK，不创建 Broker 或生产者。
 * <p>先启动 {@link BrokerExample}，再直接运行 {@code main}，沿用它定义的 Topic 和消费组。
 * 业务位于 {@link TextMessageListener}；{@code main} 把监听器传给 SDK，再调用 {@link PushConsumer#start()}。
 *
 * <p>源码对照：{@link org.apache.rocketmq.client.java.example.PushConsumerExample 上游 PushConsumerExample：注册 MessageListener 并启动消费}。
 */
@Slf4j
public final class PushConsumerExample {
    /**
     * 示例类只提供程序入口。
     */
    private PushConsumerExample() {
    }

    /**
     * 启动消费后返回；SDK 的非守护线程继续运行，JVM 正常退出时先关闭消费者，再释放连接。
     *
     * @param args 示例不读取命令行参数
     * @throws InterruptedException 等待消费者关闭被中断
     */
    public static void main(String[] args) throws InterruptedException, ClientException {
        // 1. 准备消费配置与业务监听器；订阅使用 BrokerExample 的常量。
        ConsumerConfig consumerConfig =
                ConsumerConfig.builder().consumeWorkerThreadCount(2).build();
        TextMessageListener listener = new TextMessageListener();
        Duration rpcTimeout = Duration.ofSeconds(3);

        // 2. 直接创建 SDK 连接和消费者；初始化失败也要释放已经创建的资源。
        RpcClientImpl grpcBrokerClient =
                new RpcClientImpl(BrokerExample.HOST, BrokerExample.PORT, rpcTimeout);
        ClientManager clientManager = new ClientManagerImpl(List.of(grpcBrokerClient));
        PushConsumer consumer = null;
        try {
            consumer =
                    new PushConsumerImpl(
                            clientManager,
                            BrokerExample.TOPIC,
                            BrokerExample.CONSUMER_GROUP,
                            listener,
                            consumerConfig);
            consumer.start();
            PushConsumer runningConsumer = consumer;
            Thread shutdownHookThread =
                    new Thread(
                            () -> {
                                try (clientManager;
                                     runningConsumer) {
                                    log.info(
                                            "CONSUMER_STOPPING group={}",
                                            BrokerExample.CONSUMER_GROUP);
                                } catch (InterruptedException interruptedException) {
                                    Thread.currentThread().interrupt();
                                    log.warn("等待消费者关闭时被中断", interruptedException);
                                } catch (ClientException | RuntimeException runtimeException) {
                                    log.error("消费者关闭失败", runtimeException);
                                }
                            },
                            "mq-example-consumer-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdownHookThread);
        } catch (ClientException | RuntimeException | Error failureThrowable) {
            try (clientManager;
                 PushConsumer currentConsumer = consumer) {
                throw failureThrowable;
            }
        }

        // 3. SDK 的非守护线程继续接收和处理消息，main 不读控制台输入。
        log.info(
                "CONSUMER_READY topic={} group={}",
                BrokerExample.TOPIC,
                BrokerExample.CONSUMER_GROUP);
    }
}
