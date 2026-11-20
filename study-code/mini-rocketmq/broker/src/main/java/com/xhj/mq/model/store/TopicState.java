package com.xhj.mq.model.store;

import lombok.Data;

/**
 * TopicState
 *
 * @author XJks
 * @description Topic 的恢复校验信息；不同 Topic 各自保存消息类型、队列数量和轮询位置。
 */
@Data
public final class TopicState {
    /**
     * Topic 名称。
     */
    private String topicName;

    /**
     * NORMAL、FIFO 或 DELAY。
     */
    private String messageType;

    /**
     * 本 Broker 上的队列数量。
     */
    private int queueCount;

    /**
     * 本 Topic 下次非 FIFO 发送选择的轮询队列号，不是新增队列的编号。
     * TODO:
     *  <ol>
     *  <li>新目录初值/旧目录恢复：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.store.DefaultMessageStore#load}；新对象初值 0，旧值从正式检查点读取并校验。
     *  </li>
     *  <li>生产者推进：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → Controller.getTopicName2State().get(topic)
     *  → setNextQueueId((旧值+1)%queueCount)。
     *  </li>
     *  </ol>
     *  两个请求入口都只在非 FIFO 的追加路径推进；领取、Ack、续期、心跳和后台首次放行不改变它。
     */
    private int nextQueueId;
}
