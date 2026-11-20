package com.xhj.mq.broker.processor;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.consumer.MessageDeliveryState;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.store.MessageConsumeProgress;
import com.xhj.mq.model.store.StoredMessage;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;
import com.xhj.mq.store.MessageStore;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;

/**
 * PopMessageProcessor
 *
 * @author XJks
 * @description 按各组 readyOffsets 检查候选记录，应用 FIFO 批次限制并创建领取凭据；达到次数上限时走死信兜底。
 * <p>源码对照：{@link org.apache.rocketmq.broker.processor.PopMessageProcessor}。
 * 本例不复制 RemotingCommand 与集群设施，直接使用共享消息模型；操作仍由处理器实现，而非回到 Controller 执行业务。
 * TODO:状态修改与磁盘检查点保存统一持有 brokerController 监视器。
 *  这把共享状态锁是本例存储适配，不是官方每队列锁的原样实现；不要给各处理器换成独立锁。
 */
@Slf4j
public class PopMessageProcessor {
    /**
     * 所属 Broker，拥有共享存储、状态和其他处理器。
     */
    protected final BrokerController brokerController;

    /**
     * 对应上游处理器的 Controller 持有关系。
     */
    public PopMessageProcessor(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 领取一个有界批次；客户端另传字节余额的重载用于严格限制正文缓存。
     * <p>RPC 入口：{@link GrpcMessagingApplication#receiveMessage}。
     */
    public List<MessageView> receiveMessage(
            String group, MessageQueue messageQueue, int maxMessages) {
        synchronized (brokerController) {
            return receiveMessage(group, messageQueue, maxMessages, Long.MAX_VALUE);
        }
    }

    /**
     * Broker 按消费者组扫描已放行记录，为本次领取登记新凭据和不可见期限；到期未确认的记录可重新领取。
     * <p>FIFO 先检查整个旧批次，普通模式允许其他消息继续领取。正文从磁盘存储读取；
     * 队列索引在本例按行解析，正文由索引的 pos/size 定位字节区间。
     * <p>两条延迟消息的成功例子：先保存 late（二十秒）到位置 0，后保存 early（十秒）到位置 1，
     * 本组直到二十秒后才首次领取。此时 readyOffsets=[1,0]，两条都符合条件且本批条数/字节预算足够，
     * 本方法依次返回 early、late，保存位置仍为 1、0。之后两条都被该组 Ack，再次领取返回空列表；
     * 这不是删除了 readyOffsets 或消息正文，而是下面按该组 acknowledged 跳过它们。
     * <p>
     * TODO:
     *  NORMAL、DELAY、FIFO 都经过服务端领取次数上限检查；已有死信但尚未确认的记录优先补确认。
     *  本方法仅在后续领取请求到达时执行，不是后台死信扫描器；FIFO 本地次数不逐次上报。
     *  {@link MessageStore#readyOffsets(MessageQueue)} 返回候选消息的保存位置，例如 [1, 0]。
     *  Broker 先用数字 1 检查第二条保存的消息，再用 0 检查第一条；不是交换正文数组。
     *  已确认或仍被同组其他消费者占用的记录会被跳过，所以不能把列表直接当成某个消费者的实际领取次序。
     *  空轮询不增加次数；只有实际建立新领取时才增加 attempts。
     *
     * <p>源码对照：
     * {@link org.apache.rocketmq.proxy.grpc.v2.consumer.PopMessageResultFilterImpl#filterMessage RocketMQ Proxy 的 filterMessage}
     * 在 filterMessage 中返回 TO_DLQ，ConsumerProcessor 再请求转死信。
     * 本例不单独启动 Proxy，直接执行 {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue(String, ReceiptHandle, int, String)}
     * 和 {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage(String, ReceiptHandle)}；两步成功后才持久标记本组原记录已确认，失败时保留后续检查机会。
     *
     * <p>RPC 入口：{@link GrpcMessagingApplication#receiveMessage}。
     * <p>
     * TODO:
     *  <ol>
     *  <li>正常领取分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueDeliveryStates}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 设置已有 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 的身份/期限与 {@link com.xhj.mq.model.store.MessageConsumeProgress} 的次数；返回消息非空才保存。
     *  </li>
     *  <li>死信保存分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → 关联诊断及保存。
     *  </li>
     *  <li>原记录确认分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → 更新确认并保存。
     *  </li>
     *  <li>死信保存/确认收尾可恢复失败分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → catch（存储仍健康）→ 设置重试期限与 lastRequestFailure。
     *  </li>
     *  <li>FIFO 批次写入分支：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueLevelConsumerManager()}
     *  → {@link com.xhj.mq.broker.consumer.QueueLevelConsumerManager#update}；本轮 offset List 非空才写，包括必须阻挡的管理失败位置。
     *  </li>
     *  </ol>
     *  本方法没有后台启动入口；是 ReceiveMessage 请求触发扫描，空响应仍可能执行死信保存/确认收尾分支。
     *
     * @param group        使用哪一个消费者组的进度
     * @param messageQueue 本 Broker 上已被该组订阅的完整队列身份
     * @param maxMessages  本批最多领取条数，范围为 1..64
     * @param maxBytes     本批最多领取的正文字节数，不含协议开销
     * @return 已领取的消息及凭据；没有符合条件的记录时返回空列表
     */
    public List<MessageView> receiveMessage(
            String group, MessageQueue messageQueue, int maxMessages, long maxBytes) {
        synchronized (brokerController) {
            // 1. 校验消费者组、队列和客户端本次可接收的条数、字节数。
            List<MessageDeliveryState> deliveryStateList =
                    brokerController.getQueueDeliveryStates(group, messageQueue);
            if (maxMessages <= 0 || maxMessages > 64 || maxBytes < 0) {
                throw new IllegalArgumentException("接收条数须为 1..64，字节余额不能为负");
            }

            // 2. FIFO 先检查旧批次；仍有有效领取尚未结束时，不向其他消费者返回新批次。
            long now = brokerController.nanoTime();
            TopicConfig topicConfig = brokerController.getTopicConfig(messageQueue.getTopic());
            boolean fifo = topicConfig.getMessageType() == MessageType.FIFO;
            if (fifo
                    && brokerController
                            .getQueueLevelConsumerManager()
                            .checkBlock(
                                    group,
                                    messageQueue,
                                    offset ->
                                            brokerController.isDeliveryActive(
                                                    deliveryStateList.get((int) offset), now))) {
                return List.of();
            }

            // 3. 依次取 readyOffsets 中的保存位置；例如 [1, 0] 先检查位置 1，再检查位置 0。
            // 本组无需处理、已确认或仍被占用的消息会被跳过；位置没有从清单中删除。
            List<MessageView> messageViewList = new ArrayList<>();
            List<Long> batchOffsetList = new ArrayList<>();
            long bytes = 0;
            for (int offset : brokerController.getMessageStore().readyOffsets(messageQueue)) {
                if (messageViewList.size() >= maxMessages) {
                    break;
                }
                MessageDeliveryState messageDeliveryState = deliveryStateList.get(offset);
                MessageConsumeProgress messageConsumeProgress = messageDeliveryState.getProgress();
                if (messageConsumeProgress.isAcknowledged()
                        || (messageConsumeProgress.getDeliveryAttempt() > 0
                                && now - messageDeliveryState.getAvailableAt() < 0)) {
                    continue;
                }
                boolean hasDeadLetter =
                        brokerController
                                .getDeadLetterId2Record()
                                .containsKey(messageConsumeProgress.getDeadLetterId());
                if (hasDeadLetter
                        || messageConsumeProgress.getDeliveryAttempt()
                                >= brokerController.getBrokerConfig().getMaxAttempts()) {
                    // 已到上限或已有死信的消息只处理死信和确认，不再交给监听器。
                    boolean acknowledged =
                            brokerController
                                    .getSendMessageProcessor()
                                    .completeDeadLetter(
                                            group, messageQueue, offset, messageDeliveryState, now);
                    if (!acknowledged && fifo) {
                        // FIFO 必须保留未完成管理处理的位置，不能放行后面的同批消息。
                        batchOffsetList.add((long) offset);
                        break;
                    }
                    continue;
                }
                StoredMessage storedMessage =
                        brokerController.getMessageStore().getMessage(messageQueue, offset);
                if (storedMessage.getMessage().getBodySize() > maxBytes - bytes) {
                    break;
                }

                // TODO:这里修改已有 messageDeliveryState 及其引用的
                // messageConsumeProgress；列表长度和组键不变，messageViewList 只是本次返回结果。
                messageDeliveryState.setHandle(
                        brokerController.createReceiptHandle(messageQueue, offset));
                messageDeliveryState.setAvailableAt(
                        now + brokerController.getBrokerConfig().getInvisibleDuration().toNanos());
                messageConsumeProgress.setDeliveryAttempt(
                        messageConsumeProgress.getDeliveryAttempt() + 1);
                messageViewList.add(
                        new MessageView(
                                storedMessage.getMessageId(),
                                storedMessage.getMessage(),
                                messageDeliveryState.getHandle(),
                                messageConsumeProgress.getDeliveryAttempt()));
                batchOffsetList.add((long) offset);
                bytes += storedMessage.getMessage().getBodySize();
            }

            // 4. FIFO 登记本批次的队列位置；有消息返回时保存状态，再返回领取结果。
            if (fifo && !batchOffsetList.isEmpty()) {
                brokerController
                        .getQueueLevelConsumerManager()
                        .update(group, messageQueue, batchOffsetList);
            }
            if (!messageViewList.isEmpty()) {
                brokerController.saveBrokerState();
                if (log.isInfoEnabled()) {
                    for (MessageView messageView : messageViewList) {
                        log.info(
                                "BROKER_MESSAGE_CLAIMED group={} queue={} offset={} messageId={} attempt={} leaseMillis={}",
                                group,
                                messageQueue,
                                messageView.getReceiptHandle().getOffset(),
                                messageView.getMessageId(),
                                messageView.getDeliveryAttempt(),
                                brokerController
                                        .getBrokerConfig()
                                        .getInvisibleDuration()
                                        .toMillis());
                    }
                }
            }
            return List.copyOf(messageViewList);
        }
    }
}
