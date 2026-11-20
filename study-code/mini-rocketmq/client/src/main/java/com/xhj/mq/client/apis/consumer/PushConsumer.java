package com.xhj.mq.client.apis.consumer;

import com.xhj.mq.client.apis.ClientException;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

/**
 * PushConsumer
 *
 * @author XJks
 * @description 应用使用的推送消费者契约；实现类是
 * {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl}。
 * <p>对应 {@link org.apache.rocketmq.client.apis.consumer.PushConsumer} 的 API/实现分离；
 * 本例只声明当前支持的启动、关闭及观测能力，不复制 SPI 或未使用的构建器。
 */
public interface PushConsumer extends AutoCloseable {
    /**
     * 显式登记并启动接收；构造对象不会自动接收消息。
     */
    void start() throws ClientException;

    /**
     * 等待已领取消息的结果处理，有界关闭本消费者拥有的线程资源。
     */
    void close(Duration timeout) throws InterruptedException, ClientException;

    /**
     * 使用默认等待上限关闭，不关闭共享的通信客户端。
     */
    @Override
    void close() throws InterruptedException, ClientException;

    /**
     * 尚在本消费者缓存中的消息数量。
     */
    int getCachedMessageCount();

    /**
     * 尚在本消费者缓存中的正文总字节数。
     */
    long getCachedMessageBytes();

    /**
     * 有界等待首次后台诊断；重试成功也不抹掉该诊断。
     */
    Throwable awaitFailure(Duration timeout) throws InterruptedException, TimeoutException;

    /**
     * 本消费者拥有的线程是否已经真实退出。
     */
    boolean isTerminated();
}
