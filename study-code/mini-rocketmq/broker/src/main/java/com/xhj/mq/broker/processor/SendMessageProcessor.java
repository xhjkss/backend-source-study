package com.xhj.mq.broker.processor;

import com.google.common.hash.Hashing;
import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.consumer.ConsumerGroupState;
import com.xhj.mq.model.consumer.MessageDeliveryState;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.model.store.DeadLetterRecord;
import com.xhj.mq.model.store.MessageConsumeProgress;
import com.xhj.mq.proxy.common.ProxyException;
import com.xhj.mq.proxy.common.ProxyExceptionCode;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;
import com.xhj.mq.store.MessageStore;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * SendMessageProcessor
 *
 * @author XJks
 * @description 发送时校验消息类型、选择队列并追加正文；也处理次数耗尽后的死信保存。
 * <p>源码对照：{@link org.apache.rocketmq.broker.processor.SendMessageProcessor}。
 * 本例不复制 RemotingCommand 与集群设施，直接使用共享消息模型；操作仍由处理器实现，而非回到 Controller 执行业务。
 * TODO:状态修改与磁盘检查点保存统一持有 brokerController 监视器。
 *  这把共享状态锁是本例存储适配，不是官方每队列锁的原样实现；不要给各处理器换成独立锁。
 */
@Slf4j
public class SendMessageProcessor {
    /**
     * 所属 Broker，拥有共享存储、状态和其他处理器。
     */
    protected final BrokerController brokerController;

    /**
     * 对应上游处理器的 Controller 持有关系。
     */
    public SendMessageProcessor(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 生产者请求保存一条消息：FIFO 按 messageGroup 固定选择队列，普通和延迟消息在该 Topic 内轮询。
     * <p>只有磁盘存储保存成功后才返回回执；此时消费者可能尚未领取。
     *
     * <p>RPC 入口：{@link GrpcMessagingApplication#sendMessage}。
     * <p>
     * TODO:
     *  appendMessage 返回的只是当前工作状态里的位置；{@link com.xhj.mq.store.DefaultMessageStore#putMessage} 还没有发布新检查点。
     *  本方法继续在同一 Broker 锁内补齐进度并调用 {@link BrokerController#saveBrokerState()}，成功后才把 SendReceipt 交回 RPC 层。
     *  这里没有跨文件回滚事务；保存中途出错就向上传播并停止存储，下一次恢复按正式检查点解释日志。
     *
     * @param message 生产者提供的目标 Topic、正文与可选分组或首次时间
     * @return 新记录的消息编号、完整队列身份与 offset
     */
    public SendReceipt sendMessage(Message message) {
        synchronized (brokerController) {
            // 1. Broker 选择队列，追加消息，并为各消费者组登记待消费状态。
            SendReceipt receipt = appendMessage(message);

            // 2. 通过磁盘存储保存本次状态，再向生产者返回保存回执。
            brokerController.saveBrokerState();
            log.info(
                    "BROKER_MESSAGE_SAVED queue={} offset={} messageId={} bodyBytes={} scheduledAtMillis={}",
                    receipt.getMessageQueue(),
                    receipt.getOffset(),
                    receipt.getMessageId(),
                    message.getBodySize(),
                    message.getDeliveryTimestamp());
            return receipt;
        }
    }

    /**
     * Broker 保存当前消费组的死信记录；不替调用方确认原消息。
     * <p>调用方有两种：{@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, MessageQueue, int, long)} 在领取扫描中检查到次数耗尽，
     * 或 FIFO SDK 通过 {@link GrpcMessagingApplication#forwardMessageToDeadLetterQueue} 发起请求。
     * 首次保存要求有效领取；普通/延迟消息核对服务端次数，FIFO 接受 SDK 最终报告的本地次数。
     * <p>
     * TODO:
     *  FIFO 本地重试不改变 MessageDeliveryState.attempts；DeadLetterRecord.deliveryAttempts 才记录最终报告值。
     *  SDK 可能只领取一次、本地尝试三次：保存状态进度为 1，死信诊断为 3，两者不能强行保持相等。
     *  Broker 能校验令牌和报告值范围，不能独立观察远端业务是否真的执行了每一次。
     *  已保存死信时，精确匹配原令牌的重复请求不重复写入；原 Ack 已成功时也不重复写入。
     * <p>
     * TODO:
     *  不向独立死信 Topic 追加正文，也不删除原消息。deadLetterId2Record 索引同一份 DeadLetterRecord，
     *  MessageConsumeProgress.deadLetterId 关联本组进度；{@link com.xhj.mq.broker.BrokerController#saveBrokerState()} 保存
     *  topic + queueId + offset 引用，由 {@link MessageStore#getMessage(MessageQueue, long)} 读回原正文。
     *  调用方随后执行 {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage(String, ReceiptHandle)}；保存死信与原消息确认允许部分成功。
     *
     * <p>源码对照：
     * {@link org.apache.rocketmq.proxy.processor.ProducerProcessor#forwardMessageToDeadLetterQueue(org.apache.rocketmq.proxy.common.ProxyContext, org.apache.rocketmq.common.consumer.ReceiptHandle, String, String, String, String, long) RocketMQ Proxy 转死信}
     * 请求 Broker 写入死信后还会发起 Ack；本方法只保存死信引用和诊断；原记录确认由调用方后续显式执行，不能把两步合成一个状态。
     *
     * <p>RPC 入口：{@link GrpcMessagingApplication#forwardMessageToDeadLetterQueue}。
     * <p>
     * TODO:
     *  <ol>
     *  <li>客户端直接请求：{@link com.xhj.mq.proxy.grpc.v2.producer.ForwardMessageToDLQActivity#forwardMessageToDeadLetterQueue}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → 新记录写入 {@link com.xhj.mq.model.store.MessageConsumeProgress#deadLetterId MessageConsumeProgress.deadLetterId} / BrokerState.deadLetters / deadLetterId2Record，再保存。
     *  </li>
     *  <li>领取请求内兜底：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → 同一保存步骤；已有死信时复用，不再 add。
     *  </li>
     *  </ol>
     *  本方法不自动 Ack；后续确认可能来自直接 Ack RPC，或者同一 Receive 的 completeDeadLetter 管理流程。
     *
     * @param group           已耗尽尝试次数的消费组；其他组的进度不改变
     * @param receiptHandle   首次保存时有效的领取凭据；重复请求须与仍保留的同一原令牌精确匹配
     * @param deliveryAttempt 普通消息的服务端领取次数，或 FIFO SDK 最终报告的本地尝试次数
     * @param failure         失败诊断；没有业务诊断时只说明未收到成功确认，不推断业务根因
     */
    public void forwardMessageToDeadLetterQueue(
            String group, ReceiptHandle receiptHandle, int deliveryAttempt, String failure) {
        synchronized (brokerController) {
            // 1. 校验精确领取身份；已经保存的结果可重用，包括原 Ack 已成功但响应丢失的情况。
            MessageDeliveryState messageDeliveryState =
                    brokerController.getMessageDeliveryState(group, receiptHandle);
            MessageConsumeProgress messageConsumeProgress = messageDeliveryState.getProgress();
            if (!receiptHandle.equals(messageDeliveryState.getHandle())) {
                throw new ProxyException(
                        ProxyExceptionCode.INVALID_RECEIPT_HANDLE, "投递凭据已过期、被替换或不属于当前消息");
            }
            DeadLetterRecord existingDeadLetter =
                    brokerController
                            .getDeadLetterId2Record()
                            .get(messageConsumeProgress.getDeadLetterId());
            if (existingDeadLetter != null) {
                if (deliveryAttempt != existingDeadLetter.getDeliveryAttempts()) {
                    throw new IllegalArgumentException("重复死信请求的次数必须与已保存结果一致");
                }
                if (!messageConsumeProgress.isAcknowledged()) {
                    brokerController.checkActiveDelivery(receiptHandle, messageDeliveryState);
                }
                return;
            }
            brokerController.checkActiveDelivery(receiptHandle, messageDeliveryState);
            boolean fifo =
                    brokerController
                                    .getTopicConfig(receiptHandle.getMessageQueue().getTopic())
                                    .getMessageType()
                            == MessageType.FIFO;
            int expectedAttempt =
                    fifo
                            ? Math.max(
                                    messageConsumeProgress.getDeliveryAttempt(),
                                    brokerController.getBrokerConfig().getMaxAttempts())
                            : messageConsumeProgress.getDeliveryAttempt();
            if (deliveryAttempt < brokerController.getBrokerConfig().getMaxAttempts()
                    || deliveryAttempt != expectedAttempt) {
                throw new IllegalStateException("尚未达到处理次数上限，或报告次数与服务端领取状态不符");
            }

            // 2. 确认死信容量足够，再读取原消息内容并保存失败原因。
            if (brokerController.getDeadLetterId2Record().size()
                    >= brokerController.getBrokerConfig().getDeadLetterCapacity()) {
                throw new IllegalStateException("死信保存容量已满，原消息不能确认");
            }
            DeadLetterRecord deadLetterRecord = new DeadLetterRecord();
            deadLetterRecord.setDeadLetterId(UUID.randomUUID().toString());
            deadLetterRecord.setConsumerGroup(group);
            deadLetterRecord.setTopic(receiptHandle.getMessageQueue().getTopic());
            deadLetterRecord.setQueueId(receiptHandle.getMessageQueue().getQueueId());
            deadLetterRecord.setOffset(receiptHandle.getOffset());
            deadLetterRecord.setDeliveryAttempts(deliveryAttempt);
            deadLetterRecord.setFailure(
                    failure == null || failure.isEmpty()
                            ? BrokerController.UNREPORTED_FAILURE_DESCRIPTION
                            : failure);
            messageConsumeProgress.setDeadLetterId(deadLetterRecord.getDeadLetterId());
            brokerController.getBrokerState().getDeadLetters().add(deadLetterRecord);
            brokerController
                    .getDeadLetterId2Record()
                    .put(deadLetterRecord.getDeadLetterId(), deadLetterRecord);
            brokerController.saveBrokerState();
            log.info(
                    "BROKER_DEAD_LETTER_SAVED group={} queue={} offset={} attempts={} deadLetterId={}",
                    group,
                    receiptHandle.getMessageQueue(),
                    receiptHandle.getOffset(),
                    deliveryAttempt,
                    deadLetterRecord.getDeadLetterId());
        }
    }

    /**
     * 生产者发送供订阅该 Topic 的所有消费组独立消费。
     * TODO:
     *  <ol>
     *  <li>生产者请求根入口：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}。
     *  </li>
     *  </ol>
     *  此入口取得 BrokerController.getBrokerState().group2Deliveries[group] 加 {@link com.xhj.mq.model.store.MessageConsumeProgress}，并取得 getGroup2State()[group].queue2DeliveryStateList[Q] 加 {@link com.xhj.mq.model.consumer.MessageDeliveryState}（{@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress} 引用同一 {@link com.xhj.mq.model.store.MessageConsumeProgress} 对象）。
     *  随后写首次可领状态/检查定时器启动/推进非 FIFO 轮询；并非此方法自己统一提交，调用方 sendMessage 在补齐状态后保存。
     *  不创建组/队列键，也不登记 FIFO 批次。
     *
     * TODO:
     *  <ol>
     *  <li>发送根入口：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage} → {@link #sendMessage(Message)} → 本方法；先按 Topic 校验 FIFO 必须带 messageGroup，再用 consistentHash(messageGroup.hashCode(), queueCount) 在该 Broker 内选队列。
     *  </li>
     *  <li>生产者 SDK 先选 Broker，本方法再选 Queue；两个阶段使用的哈希并不相同。同一组的稳定路由要求节点与队列配置不变；不同消息组也可能落在同一 Queue，不是一组一条物理队列。
     *  </li>
     *  <li>随后 {@link com.xhj.mq.store.DefaultMessageStore#putMessage} 将完整 Message（含原 messageGroup）与消息编号一起保存。为订阅组创建消费进度时遍历的是 consumerGroup，不按 messageGroup 创建另一套消费者组状态。
     *  </li>
     *  </ol>
     *  本方法不解析正文中的订单号等应用字段；应用想按哪个顺序键组织消息，必须在 Message 构造时明确填写。
     */
    public SendReceipt appendMessage(Message message) {
        // 1. 按消息中的 Topic 查配置，检查正文大小、消息分组和定时时间是否符合该 Topic 类型。
        brokerController.checkBrokerAvailable();
        Objects.requireNonNull(message, "message");
        TopicConfig topicConfig = brokerController.getTopicConfig(message.getTopic());
        if (message.getBodySize() > brokerController.getBrokerConfig().getMaxMessageBytes()) {
            throw new IllegalArgumentException("正文超过单条字节上限");
        }
        boolean fifo = topicConfig.getMessageType() == MessageType.FIFO;
        if (fifo != (message.getMessageGroup() != null)) {
            throw new IllegalArgumentException("FIFO 必须提供 messageGroup，非 FIFO 主题不接受分组消息");
        }
        if ((topicConfig.getMessageType() == MessageType.DELAY)
                != (message.getDeliveryTimestamp() != null)) {
            throw new IllegalArgumentException("DELAY 主题必须指定首次投递时间，其他主题不接受定时消息");
        }

        // 2. FIFO 按消息组固定选择队列；其他模式使用下一轮询队列。
        // TODO:先选 Topic，再在它的队列内路由；不同 Topic 都可以有 Queue 0。
        List<MessageQueue> queueList =
                brokerController.getTopicName2QueueList().get(message.getTopic());
        int nextQueueId =
                brokerController.getTopicName2State().get(message.getTopic()).getNextQueueId();
        int queueId =
                fifo
                        ? Hashing.consistentHash(
                                message.getMessageGroup().hashCode(), queueList.size())
                        : nextQueueId;
        MessageQueue messageQueue = queueList.get(queueId);

        // 3. 存储追加一份正文；各订阅消费者组分别登记状态。
        SendReceipt receipt = brokerController.getMessageStore().putMessage(messageQueue, message);
        for (Map.Entry<String, ConsumerGroupState> entry :
                brokerController.getGroup2State().entrySet()) {
            List<MessageDeliveryState> deliveryStateList =
                    entry.getValue().getQueue2DeliveryStateList().get(messageQueue);
            if (deliveryStateList == null) {
                continue;
            }
            MessageConsumeProgress messageConsumeProgress = new MessageConsumeProgress();
            messageConsumeProgress.setTopic(messageQueue.getTopic());
            messageConsumeProgress.setQueueId(messageQueue.getQueueId());
            messageConsumeProgress.setOffset(receipt.getOffset());
            brokerController
                    .getBrokerState()
                    .getGroup2Deliveries()
                    .get(entry.getKey())
                    .add(messageConsumeProgress);
            // TODO:持久进度列表和运行状态列表各追加一次；新 MessageDeliveryState.progress 引用当前
            // messageConsumeProgress，后续改字段无需复制回填。
            deliveryStateList.add(new MessageDeliveryState(messageConsumeProgress));
        }

        // 4. 登记消息首次可领取的时间，必要时启动 Broker 的定时检查。
        // TODO:首次定时属于消息本身；到期前不进入可消费列表，不能复用每个组的 availableAt。
        brokerController
                .getMessageStore()
                .makeAvailableAt(
                        receipt,
                        message.getDeliveryTimestamp(),
                        brokerController.getMillisTimeSupplier().getAsLong());
        brokerController.startDelayedMessageReleaseTimerIfNeeded();

        // 5. 推进本 Topic 的轮询位置；消费者随后发 RPC 查询，这里不持有客户端的唤醒队列。
        if (!fifo) {
            brokerController
                    .getTopicName2State()
                    .get(message.getTopic())
                    .setNextQueueId((nextQueueId + 1) % queueList.size());
        }

        return receipt;
    }

    /**
     * 领取扫描发现某条消息应进入死信：先保存死信，再确认原记录；已有死信只补确认。
     * 调用方持有 Broker 锁。返回 false 表示死信保存或确认尚未完成，不代表可以返回原消息。
     * TODO:
     *  <ol>
     *  <li>保存死信子链：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#forwardMessageToDeadLetterQueue}
     *  → 尚未存在诊断时保存，再进入确认子链。
     *  </li>
     *  <li>确认原消息子链：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → 仅保存成功或已有诊断后执行。
     *  </li>
     *  <li>可恢复错误记录子链：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → catch（存储仍健康）→ 设置稍后可领时间和 lastRequestFailure，FIFO 保留阻挡位置。
     *  </li>
     *  </ol>
     *  这个死信保存/确认收尾由 Receive 请求触发，不是后台扫描器主动调用；存储已经失败则直接向上抛出。
     */
    public boolean completeDeadLetter(
            String group,
            MessageQueue messageQueue,
            int offset,
            MessageDeliveryState messageDeliveryState,
            long now) {
        messageDeliveryState.setHandle(brokerController.createReceiptHandle(messageQueue, offset));
        messageDeliveryState.setAvailableAt(
                now + brokerController.getBrokerConfig().getInvisibleDuration().toNanos());
        try {
            MessageConsumeProgress messageConsumeProgress = messageDeliveryState.getProgress();
            if (!brokerController
                    .getDeadLetterId2Record()
                    .containsKey(messageConsumeProgress.getDeadLetterId())) {
                forwardMessageToDeadLetterQueue(
                        group,
                        messageDeliveryState.getHandle(),
                        messageConsumeProgress.getDeliveryAttempt(),
                        BrokerController.UNREPORTED_FAILURE_DESCRIPTION);
            }
            brokerController
                    .getAckMessageProcessor()
                    .ackMessage(group, messageDeliveryState.getHandle());
            return true;
        } catch (RuntimeException runtimeException) {
            if (brokerController.getMessageStore().hasFailure()) {
                throw runtimeException;
            }
            // 存储仍健康：保留原记录和已有的死信，下次扫描到期后再完成管理动作。
            messageDeliveryState.setAvailableAt(
                    now + brokerController.getBrokerConfig().getRetryDelay().toNanos());
            messageDeliveryState.setLastRequestFailure(runtimeException);
            return false;
        }
    }
}
