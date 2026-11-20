package com.xhj.mq.example.producer;

import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.ClientManagerImpl;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.client.java.rpc.RpcClientImpl;
import com.xhj.mq.example.broker.BrokerExample;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.SendReceipt;

import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

/**
 * ProducerNormalMessageExample
 *
 * @author XJks
 * @description 独立的生产者入口：应用构造文本消息并调用 SDK，不启动 Broker，也不创建消费线程。
 * <p>先启动 {@link BrokerExample}，再直接运行 {@code main}。每次运行发送一条消息。
 * 构造 Message → Producer.send → ProducerImpl.send0 → RpcClientImpl.sendMessage → Proxy Activity → Broker Processor。
 * 返回回执只表示保存成功，不等待消费者完成业务。
 *
 * <p>源码对照：{@link org.apache.rocketmq.client.java.example.ProducerNormalMessageExample 上游 ProducerNormalMessageExample：普通消息发送用法}。
 */
@Slf4j
public final class ProducerNormalMessageExample {
    /**
     * 每次运行发布的文本；可直接修改它来观察不同正文。
     */
    private static final String TEXT = "hello";

    /**
     * 示例类只提供程序入口。
     */
    private ProducerNormalMessageExample() {
    }

    /**
     * 连接现有 Broker，发送一条文本并释放本程序拥有的通信资源。
     *
     * @param args 示例不读取命令行参数
     * @see Producer#send(Message)
     */
    public static void main(String[] args) throws ClientException {
        // 1. 连接已启动的本地 Broker；ClientManager 接管并关闭本次连接。
        Duration rpcTimeout = Duration.ofSeconds(3);
        RpcClientImpl grpcBrokerClient =
                new RpcClientImpl(BrokerExample.HOST, BrokerExample.PORT, rpcTimeout);
        try (ClientManager clientManager = new ClientManagerImpl(List.of(grpcBrokerClient))) {
            Producer producer = new ProducerImpl(clientManager);

            // 2. 把固定文本编码成字节，直接调用 SDK 发送。
            byte[] body = TEXT.getBytes(StandardCharsets.UTF_8);
            Message message = new Message(BrokerExample.TOPIC, body);
            SendReceipt receipt = producer.send(message);
            log.info(
                    "SEND_SAVED messageId={} broker={} queue={} offset={}",
                    receipt.getMessageId(),
                    receipt.getMessageQueue().getBrokerName(),
                    receipt.getMessageQueue().getQueueId(),
                    receipt.getOffset());
        }
    }
}
