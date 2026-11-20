package com.xhj.mq.example.broker;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Path;

/**
 * BrokerExample
 *
 * @author XJks
 * @description 独立的教学服务端入口：定义 Topic 与订阅，启动一个 Broker 和网络服务，不创建任何生产者或消费者。
 * <p>直接运行 {@code main}。本地地址、Topic 和消费组由下面的常量统一定义，两个客户端示例复用这组配置。
 * Broker 使用工作目录下 data/example-broker 的磁盘存储，退出后仍保留已提交消息与各组进度。
 * <p>{@code main} 直接启动 {@link GrpcServer}；退出时先关闭网络，再关闭 {@link BrokerController}。
 */
@Slf4j
public final class BrokerExample {
    /**
     * 生产者和消费者要连接的本机回环地址，与 GrpcServer 的监听地址对应。
     */
    public static final String HOST = "127.0.0.1";

    /**
     * 三个入口共同使用的固定端口。
     */
    public static final int PORT = 50051;

    /**
     * 生产者发布、消费者订阅的普通 Topic。
     */
    public static final String TOPIC = "notifications";

    /**
     * 消费者重启时沿用的消费组。
     */
    public static final String CONSUMER_GROUP = "notification-printer";

    /**
     * 示例类只提供程序入口。
     */
    private BrokerExample() {
    }

    /**
     * 启动服务端后返回；gRPC 非守护线程使进程继续监听，JVM 正常退出时释放资源。
     *
     * @param args 示例不读取命令行参数
     * @throws IOException 网络启动失败
     */
    public static void main(String[] args) throws IOException {
        // 1. 定义普通 Topic 和消费组订阅；两个客户端示例使用同一组常量。
        TopicConfig topicConfig =
                TopicConfig.builder()
                        .topicName(TOPIC)
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore =
                new DefaultMessageStore(Path.of("data", "example-broker"));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName("example-broker")
                        .messageStore(messageStore)
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .build();

        // 2. 启动网络服务；如果启动失败，关闭已创建的资源并把原异常交给调用方。
        BrokerController brokerController = new BrokerController(brokerConfig);
        GrpcServer grpcServer = new GrpcServer(brokerController, PORT);
        try {
            grpcServer.start();
            Thread shutdownHookThread =
                    new Thread(
                            () -> {
                                try (brokerController;
                                     grpcServer) {
                                    log.info("BROKER_STOPPING port={}", PORT);
                                } catch (RuntimeException runtimeException) {
                                    log.error("Broker 关闭失败", runtimeException);
                                }
                            },
                            "mq-example-broker-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdownHookThread);
        } catch (IOException | RuntimeException | Error failureThrowable) {
            try (brokerController;
                 grpcServer) {
                throw failureThrowable;
            }
        }

        // 3. gRPC 的非守护线程继续接收请求，main 无需等待控制台输入。
        log.info(
                "BROKER_READY host={} port={} topic={} group={}",
                HOST,
                grpcServer.getPort(),
                TOPIC,
                CONSUMER_GROUP);
    }
}
