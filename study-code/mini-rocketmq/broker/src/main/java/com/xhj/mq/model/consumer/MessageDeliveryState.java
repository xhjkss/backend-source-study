package com.xhj.mq.model.consumer;

import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.store.MessageConsumeProgress;

import lombok.Data;

/**
 * MessageDeliveryState
 *
 * @author XJks
 * @description 某消费组对某条消息的进程内领取信息；通过 progress 引用唯一的持久化进度。
 * <p>领取次数、确认结果和死信编号只在 progress 保存一次。当前凭据、nanoTime 期限及异常不写文件。
 * <p>
 * TODO:
 *  {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
 *  为当前进程建立 handle 和 availableAt，同时递增 progress 中的 Broker 领取次数。
 *  {@link com.xhj.mq.broker.processor.AckMessageProcessor#ackMessage(String, ReceiptHandle)}
 *  将确认结果和已确认令牌写入同一份 progress。重启只恢复这些保存数据，不恢复旧的未确认领取期限。
 */
@Data
public final class MessageDeliveryState {
    /**
     * 所属组对这条消息的保存进度，与 BrokerState 中的记录是同一对象。
     * TODO:
     *  <ol>
     *  <li>生产者创建引用：{@link com.xhj.mq.proxy.grpc.v2.producer.SendMessageActivity#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#sendMessage}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#appendMessage}
     *  → 将新 {@link com.xhj.mq.model.store.MessageConsumeProgress} 加持久 List，再 {@code new MessageDeliveryState(messageConsumeProgress)} 加运行队列 List。
     *  </li>
     *  <li>构造恢复引用：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreConsumerProgress}
     *  → {@code new MessageDeliveryState(savedMessageConsumeProgress)}。
     *  </li>
     *  </ol>
     *  progress 引用之后不替换；其对象字段的写入入口各自列在 MessageConsumeProgress.deliveryAttempt、acknowledged、failure、deadLetterId 等属性旁。
     *  运行与持久视图在本组共享同一 {@link com.xhj.mq.model.store.MessageConsumeProgress}，不与其他消费组共享。
     */
    private final MessageConsumeProgress progress;

    /**
     * 当前领取凭据；尚未领取或等待再次领取时可以为空。
     * TODO:
     *  <ol>
     *  <li>正常领取设新身份：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → getQueueDeliveryStates
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#handle MessageDeliveryState.handle}=新 ReceiptHandle。
     *  </li>
     *  <li>续期替换身份：{@link com.xhj.mq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration}
     *  → getMessageDeliveryState
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#handle MessageDeliveryState.handle}=新 ReceiptHandle。
     *  </li>
     *  <li>领取兜底供死信保存/确认使用的临时领取凭据：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#handle MessageDeliveryState.handle}=临时 ReceiptHandle，用于转死信与确认。
     *  </li>
     *  <li>构造恢复：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreConsumerProgress}
     *  → 未确认时设 null；已确认时按 acknowledgedDeliveryId 重建，只用于重复 Ack。
     *  </li>
     *  </ol>
     *  新建 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 对象的 {@link com.xhj.mq.model.consumer.MessageDeliveryState#handle MessageDeliveryState.handle} 默认 null；生产者与管理重发的创建入口见 progress。时间到期不自动写 null，直接 Ack 也不清空本字段。
     */
    private ReceiptHandle handle;

    /**
     * 再次允许本组领取的单调时间，单位为纳秒，不跨进程保存。
     * TODO:
     *  <ol>
     *  <li>正常领取：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → 已有 {@link com.xhj.mq.model.consumer.MessageDeliveryState#availableAt MessageDeliveryState.availableAt}=now+invisibleDuration。
     *  </li>
     *  <li>续期：{@link com.xhj.mq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration}
     *  → {@link com.xhj.mq.model.consumer.MessageDeliveryState#availableAt MessageDeliveryState.availableAt}=now+本次核准时长。
     *  </li>
     *  <li>领取兜底管理阶段：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → 先为供死信保存/确认使用的临时领取凭据设不可见期限。
     *  </li>
     *  <li>领取兜底可恢复失败：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → catch（存储仍健康）→ {@link com.xhj.mq.model.consumer.MessageDeliveryState#availableAt MessageDeliveryState.availableAt}=now+retryDelay。
     *  </li>
     *  <li>构造恢复：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreBrokerState}
     *  → {@link com.xhj.mq.broker.BrokerController#restoreConsumerProgress}
     *  → 按新进程的 nanoTime 初始化，不沿用旧进程绝对读数。
     *  </li>
     *  </ol>
     *  新建 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 对象的 {@link com.xhj.mq.model.consumer.MessageDeliveryState#availableAt MessageDeliveryState.availableAt} 默认 0，实际创建入口见 progress；自然到期只改变 isDeliveryActive 的判断，不触发 Setter 或批次 Map 删除。
     */
    private long availableAt;

    /**
     * 最近一次服务端管理请求异常，仅供当前进程诊断。
     * TODO:
     *  <ol>
     *  <li>唯一写入链：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.processor.SendMessageProcessor#completeDeadLetter}
     *  → catch（死信/确认收尾失败且存储仍健康）→ setLastRequestFailure。
     *  </li>
     *  </ol>
     *  这里没有直接 Ack RPC/直接死信 RPC 的异常捕获入口，也没有后台失败写入入口。
     *  普通业务失败由 SDK 本地报告，Broker 不接收该异常；本字段只保留最近的死信保存/确认 Throwable，没有成功后自动清空步骤，重启不恢复。
     */
    private Throwable lastRequestFailure;
}
