package com.xhj.mq.client.java.impl;

import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.java.rpc.RpcClient;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.route.TopicRouteData;

import java.util.List;

/**
 * 固定地址下的客户端管理契约；实现类 ClientManagerImpl 持有 RpcClient。
 */
public interface ClientManager extends AutoCloseable {
    /**
     * 当前支持的 getTopicRouteData 操作。
     */
    TopicRouteData getTopicRouteData(String topic) throws ClientException;

    /**
     * 当前支持的 receive 操作。
     */
    List<MessageView> receive(
            String group, MessageQueue messageQueue, int maxMessages, long maxBytes)
            throws ClientException;

    /**
     * 当前支持的 acknowledge 操作。
     */
    void acknowledge(String group, ReceiptHandle receiptHandle) throws ClientException;

    /**
     * 调整本次领取的不可见时长；普通失败重试和长任务续期共用此入口。
     */
    ReceiptHandle changeInvisibleDuration(
            String group, ReceiptHandle receiptHandle, long invisibleDurationNanos)
            throws ClientException;

    /**
     * 当前支持的 forwardMessageToDeadLetterQueue 操作。
     */
    void forwardMessageToDeadLetterQueue(
            String group, ReceiptHandle receiptHandle, int deliveryAttempt, Throwable throwable)
            throws ClientException;

    /**
     * 当前支持的 registerConsumer 操作。
     */
    void registerConsumer(String topic, String group, String clientId) throws ClientException;

    /**
     * 当前支持的 unregisterConsumer 操作。
     */
    void unregisterConsumer(String topic, String clientId) throws ClientException;

    /**
     * 当前支持的 nanoTime 操作。
     */
    long nanoTime();

    /**
     * 当前支持的 close 操作。
     */
    void close();

    List<RpcClient> getRpcClientsByRoute(TopicRouteData topicRouteData);

    RpcClient getRpcClient(String endpoint);
}
