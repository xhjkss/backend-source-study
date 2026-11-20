package com.xhj.mq.broker.processor;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.model.consumer.MessageDeliveryState;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.store.MessageConsumeProgress;
import com.xhj.mq.proxy.common.ProxyException;
import com.xhj.mq.proxy.common.ProxyExceptionCode;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;

import lombok.extern.slf4j.Slf4j;

/**
 * AckMessageProcessor
 *
 * @author XJks
 * @description 校验当前领取或重复确认，将本组进度标记为已确认并保存；不删除正文或其他组进度。
 * <p>源码对照：{@link org.apache.rocketmq.broker.processor.AckMessageProcessor}。
 * 本例不复制 RemotingCommand 与集群设施，直接使用共享消息模型；操作仍由处理器实现，而非回到 Controller 执行业务。
 * TODO:状态修改与磁盘检查点保存统一持有 brokerController 监视器。
 *  这把共享状态锁是本例存储适配，不是官方每队列锁的原样实现；不要给各处理器换成独立锁。
 */
@Slf4j
public class AckMessageProcessor {
    /**
     * 所属 Broker，拥有共享存储、状态和其他处理器。
     */
    protected final BrokerController brokerController;

    /**
     * 对应上游处理器的 Controller 持有关系。
     */
    public AckMessageProcessor(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * Broker 接受消费者 SDK 的确认，修改当前组的进度并保存；正文和其他组的状态保持不变。
     * <p>当前未确认凭据必须仍有效；相同已确认凭据重复请求直接成功返回。
     *
     * <p>RPC 入口：{@link GrpcMessagingApplication#ackMessage}。
     * <p>
     * TODO:
     *  确认只改变本组 MessageConsumeProgress，不追加另一条 hello 正文，也不把原 ConsumeQueue 索引删除。
     *  {@link BrokerController#saveBrokerState()} 仍会按顺序 force 日志/索引并发布新的进度检查点；没有新增正文时日志末尾可以保持不变。
     *  只有检查点保存成功才返回确认成功并唤醒本地观察者；内存先设 acknowledged 不等于磁盘已经确认。
     * <p>
     * TODO:
     *  <ol>
     *  <li>客户端确认入口：{@link com.xhj.mq.proxy.grpc.v2.consumer.AckMessageActivity#ackMessage}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → {@link com.xhj.mq.broker.BrokerController#getMessageDeliveryState}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 确认字段
     *  → 保存。
     *  </li>
     *  <li>领取内兜底确认入口：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage}
     *  → 同一 {@link com.xhj.mq.model.consumer.MessageDeliveryState#progress MessageDeliveryState.progress}
     *  → 确认字段
     *  → 保存。
     *  </li>
     *  </ol>
     *  首次有效确认不删运行列表项、持久进度项或批次偏移；相同已确认令牌返回，不再设置/保存。
     *
     * @param group         确认属于哪一个消费者组
     * @param receiptHandle 本组对这条原记录当前认可的领取凭据
     */
    public void ackMessage(String group, ReceiptHandle receiptHandle) {
        synchronized (brokerController) {
            // 1. Broker 核对消费者组和最新凭据；相同已确认凭据再次请求时直接返回。
            MessageDeliveryState messageDeliveryState =
                    brokerController.getMessageDeliveryState(group, receiptHandle);
            MessageConsumeProgress messageConsumeProgress = messageDeliveryState.getProgress();
            if (!receiptHandle.equals(messageDeliveryState.getHandle())) {
                throw new ProxyException(
                        ProxyExceptionCode.INVALID_RECEIPT_HANDLE, "投递凭据已过期、被替换或不属于当前消息");
            }
            if (messageConsumeProgress.isAcknowledged()) {
                log.debug(
                        "BROKER_ACK_DUPLICATE group={} queue={} offset={}",
                        group,
                        receiptHandle.getMessageQueue(),
                        receiptHandle.getOffset());
                return;
            }

            // 2. 仅允许有效领取完成确认；修改本组消费状态，不删除原消息正文。
            brokerController.checkActiveDelivery(receiptHandle, messageDeliveryState);
            // TODO:当前 messageConsumeProgress 与 BrokerState.group2Deliveries
            // 中是同一个对象；修改确认字段不需要复制回填，也不删除批次偏移。
            messageConsumeProgress.setAcknowledged(true);
            messageConsumeProgress.setAcknowledgedDeliveryId(receiptHandle.getDeliveryId());

            // 3. 保存确认后唤醒 awaitAcknowledged 的本地观察线程，不是向 SDK 推送下一条消息。
            brokerController.saveBrokerState();
            log.info(
                    "BROKER_MESSAGE_ACKED group={} queue={} offset={} attempt={}",
                    group,
                    receiptHandle.getMessageQueue(),
                    receiptHandle.getOffset(),
                    messageConsumeProgress.getDeliveryAttempt());
            brokerController.notifyAll();
        }
    }
}
