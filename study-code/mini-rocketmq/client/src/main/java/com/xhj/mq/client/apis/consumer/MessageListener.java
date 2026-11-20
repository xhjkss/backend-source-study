package com.xhj.mq.client.apis.consumer;

import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.MessageView;

/**
 * MessageListener
 *
 * @author XJks
 * @description 应用提供的消息处理入口，由消费线程池调用，不能在这里关闭消费者。
 * <p>普通消费可能同时调用同一个监听器，应用自己保证共享业务数据的线程安全。
 */
@FunctionalInterface
public interface MessageListener {
    /**
     * 应用同步处理一条 MessageView 并返回结果，不创建或提交 Future。
     * 返回 SUCCESS 后 SDK 才确认；抛出异常与返回 FAILURE 都走各自的消费失败策略。
     */
    ConsumeResult consume(MessageView messageView) throws Exception;
}
