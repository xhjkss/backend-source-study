package com.xhj.mq.model.consumer;

import com.xhj.mq.model.message.MessageQueue;

import lombok.Data;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * ConsumerGroupState
 *
 * @author XJks
 * @description 一个消费组在当前 Broker 进程中的逐条领取状态；不持有线程、连接或 FIFO 管理器。
 * <p>按队列分别建表，列表下标就是消息 offset；各项引用唯一的持久化消费进度。
 */
@Data
public final class ConsumerGroupState {
    /**
     * 本组已订阅队列到逐条领取状态；不同消费组不共享这些状态。
     * TODO:
     *  <ol>
     *  <li>构造空列表：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link #ConsumerGroupState(java.util.List)}
     *  → 每个订阅 Q 的空 List。
     *  </li>
     *  <li>恢复加成员：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreConsumerProgress}
     *  → Q 的 {@code List<MessageDeliveryState>} 追加 {@code new MessageDeliveryState(savedMessageConsumeProgress)}。
     *  </li>
     *  <li>生产者加成员：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → Controller.getGroup2State/group
     *  → 本 Map.get(Q)
     *  → {@code List<MessageDeliveryState>} 追加 {@code new MessageDeliveryState(messageConsumeProgress)}。
     *  </li>
     *  <li>正常领取：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → List[offset]，只改已有 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 与 {@link com.xhj.mq.model.store.MessageConsumeProgress}。
     *  </li>
     *  <li>客户端直接确认：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}，只改 {@link com.xhj.mq.model.store.MessageConsumeProgress}。
     *  </li>
     *  <li>续期：{@link com.xhj.mq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}，只改 {@link com.xhj.mq.model.consumer.MessageDeliveryState}。
     *  </li>
     *  <li>客户端主动死信：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}，改 {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId}。
     *  </li>
     *  <li>领取兜底：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → 同一 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 与 {@link com.xhj.mq.model.store.MessageConsumeProgress}，可能保存死信、确认，或登记管理失败。
     *  </li>
     *  <li>关闭 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → 清空每个 Q 的 List，保留 Q 键。
     *  </li>
     *  </ol>
     *  同一队列 List 的下标才是 queueOffset；BrokerState.group2Deliveries[group] 混合队列，不可直接用这个下标。
     *  {@link com.xhj.mq.model.consumer.MessageDeliveryState} 的 {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 引用本组的 {@link com.xhj.mq.model.store.MessageConsumeProgress}；两个列表显式追加成员，字段共享引用不等于增删自动同步。
     */
    private final Map<MessageQueue, List<MessageDeliveryState>> queue2DeliveryStateList =
            new HashMap<>();

    /**
     * 为已订阅队列建立空表；消息恢复或追加时再放入逐条状态。
     */
    public ConsumerGroupState(List<MessageQueue> messageQueueList) {
        messageQueueList.forEach(queue -> queue2DeliveryStateList.put(queue, new ArrayList<>()));
    }
}
