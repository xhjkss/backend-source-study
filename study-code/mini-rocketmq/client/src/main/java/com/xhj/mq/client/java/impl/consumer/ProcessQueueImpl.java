/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Modified for this project (2026): simplified message handling and Chinese teaching comments.

package com.xhj.mq.client.java.impl.consumer;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.java.exception.ProxyTimeoutException;
import com.xhj.mq.client.java.message.MessageViewImpl;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;

import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * ProcessQueueImpl
 *
 * @author XJks
 * @description 一个 Broker 队列在消费者中的接收缓存及消费结果处理组件，不是 java.util.Queue。
 * <p>对应 {@link org.apache.rocketmq.client.java.impl.consumer.ProcessQueueImpl}：
 * 接收结果登记后交给 ConsumeService，业务结果通过 eraseMessage/eraseFifoMessage 回到本组件。
 * 本组件与上游一样持有所属消费者，不用另一套策略回调替换该关系。
 * <p>本例保留原凭据到 MessageView 的 Map 与续期管理；等待 FutureStub 的同步模型适配由共享工作池执行，
 * 不复制上游动态分配、损坏消息和异步网络 Future 的全套设施。
 */
@Slf4j
public class ProcessQueueImpl implements ProcessQueue {
    /**
     * 所属消费者；线程、通信、配置与诊断的生命周期由它管理。
     */
    private final PushConsumerImpl consumer;

    /**
     * 所属 Broker 队列，与上游 mq 字段对应。
     */
    private final MessageQueue mq;

    /**
     * 原领取凭据到本地视图；续期不改缓存键。
     * <p>
     * TODO:
     *  <ol>
     *  <li>创建 {@link PushConsumerImpl PushConsumerImpl} → 为每条服务端队列构造本对象；初始 Map 为空。首次写入根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} → 接收线程 {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} → {@link ProcessQueueImpl#receiveMessage() ProcessQueueImpl.receiveMessage} → {@link ProcessQueueImpl#onReceiveMessageResult ProcessQueueImpl.onReceiveMessageResult} → {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} → 先 {@link ReceiptHandleManager#register ReceiptHandleManager.register}，再 {@code handle2Message.put(messageView.getReceiptHandle(), messageView)}。
     *  </li>
     *  <li>批次登记失败根链：同一 {@link PushConsumerImpl#start() PushConsumerImpl.start} 接收链 → {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} 的 catch → 对响应中的每条视图撤销凭据登记、remove 缓存；没有提交本批监听器，也不向 Broker 发 Ack。
     *  </li>
     *  <li>普通结果根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的消费链 → {@link StandardConsumeService#consume StandardConsumeService.consume} → {@link ConsumeTask#call() ConsumeTask.call} 返回业务结果 → {@link ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} → Ack 或失败延期的结果 Future 成功/终止失败 → {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache} → remove。临时 RPC 重试期间暂不 remove。
     *  </li>
     *  <li>普通任务异常根链：同一 {@link PushConsumerImpl#start() PushConsumerImpl.start} 消费链 → {@link ConsumeService#consume(MessageView, Duration) ConsumeService.consume} 的本地期限校验/任务提交异常 → {@link StandardConsumeService#consume StandardConsumeService.consume} 的 onFailure → {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache}；不把这种异常伪装成已确认。
     *  </li>
     *  <li>FIFO 完成根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} 消费链 → {@link FifoConsumeService#consume FifoConsumeService.consume} → {@link FifoConsumeService#consumeIteratively FifoConsumeService.consumeIteratively} → {@link ConsumeTask#call() ConsumeTask.call} → {@link ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage}；本地失败重试时继续保留同一项，直到最终 Ack/死信后 Ack 的结果成功 → {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache}。
     *  </li>
     *  <li>FIFO 任务或最终结果异常根链：同一 {@link PushConsumerImpl#start() PushConsumerImpl.start} 消费链 → {@link FifoConsumeService#consumeIteratively FifoConsumeService.consumeIteratively} 的 eraseFifoMessageFuture.onFailure → 对当前视图及该 Iterator 尚未提交的视图调用 {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache}，不推进这条串行链。
     *  </li>
     *  <li>关闭清理根链：{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 等待真实本地线程退出 → {@link ProcessQueueImpl#drop() ProcessQueueImpl.drop} → 对尚在 Map 的视图逐条 {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache}；只移除本地占用，不删除 Broker 正文。
     *  </li>
     *  </ol>
     *  Map 操作及 cachedBytes 由本 ProcessQueueImpl 监视器保护；HashMap 遍历顺序不提供 FIFO。续期不改 Map 键，监听器返回也不立即 remove；排队、正在执行、等待本地重试和等待结果请求的消息都仍算缓存。
     */
    private final Map<ReceiptHandle, MessageView> handle2Message = new HashMap<>();

    /**
     * 尚未移除的正文总字节数，由本实例锁保护。
     * <p>
     * TODO:
     *  <ol>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} → {@link ProcessQueueImpl#receiveMessage() ProcessQueueImpl.receiveMessage} → {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages}，每次成功 put 后加上该视图正文的 bodySize；初始为 0。
     *  </li>
     *  <li>同一接收链若在 {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} 中途失败，catch 对实际移除的视图扣减；没有移除到对象时不扣，避免重复释放导致负值。
     *  </li>
     *  <li>{@link ProcessQueueImpl#handle2Message ProcessQueueImpl.handle2Message} 中逐项列出的普通/FIFO 完成与异常根链，最终统一进入 {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache}；先 remove，只有确实取到 removedMessageView 才扣其正文大小。{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} → {@link ProcessQueueImpl#drop() ProcessQueueImpl.drop} 也复用该方法。
     *  </li>
     *  </ol>
     *  读写使用与 handle2Message 同一把实例锁。这里统计正文 bytes，不统计线程、Java 对象开销；等待重试/结果请求时不变，本地次数递增与续期也不修改它。
     */
    private long cachedBytes;

    /**
     * drop 后不再接收新消息。
     * <p>
     * TODO:
     *  <ol>
     *  <li>初始 false；唯一写入根入口是 {@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} → 本地线程退出后 {@link ProcessQueueImpl#drop() ProcessQueueImpl.drop} → 设为 true，再逐条释放剩余缓存。
     *  </li>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的接收循环 → {@link ProcessQueueImpl#receiveMessage() ProcessQueueImpl.receiveMessage} 在发 RPC 前读取它；true 时直接返回。
     *  </li>
     *  </ol>
     *  volatile 提供可见性，但设置 true 不等于中断已经进入的领取 RPC；本消费者不支持重新启动，因此没有恢复 false 的入口。
     */
    private volatile boolean dropped;

    /**
     * 对应上游构造关系；不复制本例未支持的过滤表达式参数。
     */
    public ProcessQueueImpl(PushConsumerImpl consumer, MessageQueue mq) {
        this.consumer = consumer;
        this.mq = mq;
    }

    @Override
    public MessageQueue getMessageQueue() {
        return mq;
    }

    // ==================== 接收、登记与批次提交 ====================

    /**
     * 本例单个接收线程逐队列调用一次；空轮询的等待由消费者接收循环负责。
     */
    @Override
    public void receiveMessage() throws ClientException {
        if (dropped) {
            return;
        }
        List<MessageView> messageViewList;
        synchronized (this) {
            int remainingCount =
                    consumer.getConsumerConfig().getCachedMessageCountPerQueue()
                            - handle2Message.size();
            if (remainingCount == 0) {
                return;
            }
            messageViewList =
                    consumer.getClientManager()
                            .receive(
                                    consumer.getConsumerGroup(),
                                    mq,
                                    Math.min(
                                            remainingCount,
                                            consumer.getConsumerConfig().getReceiveBatchSize()),
                                    consumer.getConsumerConfig().getCachedMessageBytesPerQueue()
                                            - cachedBytes);
        }
        onReceiveMessageResult(messageViewList);
    }

    /**
     * 对应上游接收结果入口；登记完成后才允许工作线程执行监听器。
     */
    private void onReceiveMessageResult(List<MessageView> messageViewList) throws ClientException {
        if (!messageViewList.isEmpty()) {
            // 与上游一样，接收结果先登记缓存，再交给消费服务；提交与结果回调不持有缓存锁。
            cacheMessages(messageViewList);
            consumer.getConsumeService().consume(this, messageViewList);
        }
    }

    /**
     * 接收登记对应 {@link org.apache.rocketmq.client.java.impl.consumer.ProcessQueueImpl#receiveMessage()}；
     * 本例增加整批续期登记失败的回滚。
     */
    synchronized void cacheMessages(List<MessageView> messageViewList) throws ClientException {
        // 1. 整批登记和计数成功后，接收结果才能交给消费服务。
        try {
            for (MessageView messageView : messageViewList) {
                consumer.getReceiptHandleManager().register(messageView.getReceiptHandle());
                handle2Message.put(messageView.getReceiptHandle(), messageView);
                cachedBytes += messageView.getMessage().getBodySize();
            }
            if (!messageViewList.isEmpty()) {
                log.info(
                        "SDK_BATCH_CACHED group={} queue={} added={} cachedCount={} cachedBytes={}",
                        consumer.getConsumerGroup(),
                        mq,
                        messageViewList.size(),
                        handle2Message.size(),
                        cachedBytes);
            }
        } catch (ClientException | RuntimeException | Error registrationFailureThrowable) {
            // TODO: 整批登记成功后才交给消费服务；中途失败必须撤销已登记部分，避免留下永远无人处理的缓存。
            // 这里只释放客户端占用，不向 Broker 确认；Broker 在不可见期限到达后允许重新领取原记录。
            for (MessageView messageView1 : messageViewList) {
                consumer.getReceiptHandleManager().remove(messageView1.getReceiptHandle());
                MessageView removedMessageView =
                        handle2Message.remove(messageView1.getReceiptHandle());
                if (removedMessageView != null) {
                    cachedBytes -= removedMessageView.getMessage().getBodySize();
                }
            }
            // 此方法仍持有缓存锁，不调用会取得关闭等待锁的 consumer.onMessageReleased；本批尚未提交业务任务。
            throw registrationFailureThrowable;
        }
    }

    // ==================== 普通与 FIFO 消费结果 ====================

    /**
     * 对应 {@link org.apache.rocketmq.client.java.impl.consumer.ProcessQueueImpl#eraseMessage}：
     * 普通消息独立处理结果，不阻塞下一条业务。
     */
    @Override
    public void eraseMessage(MessageView messageView, ConsumeResult consumeResult) {
        ListenableFuture<Void> resultRequestFuture =
                consumeResult == ConsumeResult.SUCCESS
                        ? ackMessage(messageView)
                        : nackMessage(messageView);
        Futures.addCallback(
                resultRequestFuture,
                new FutureCallback<Void>() {
                    @Override
                    public void onSuccess(Void ignored) {
                        evictCache(messageView);
                    }

                    @Override
                    public void onFailure(Throwable throwable) {
                        consumer.recordFailure(throwable);
                        evictCache(messageView);
                    }
                },
                MoreExecutors.directExecutor());
    }

    /**
     * 对应 {@link org.apache.rocketmq.client.java.impl.consumer.ProcessQueueImpl#eraseFifoMessage}：
     * 未耗尽时延迟重做业务，最后才确认或转死信。
     * TODO:业务重试 Future 和结果请求 Future 不相同；本例返回的 Future 还包含缓存释放通知，
     *  保证下一条业务不会越过尚未结束的释放阶段。临时 RPC 故障只重试对应请求。
     * <p>
     * TODO:
     *  <ol>
     *  <li>本地次数未耗尽：{@link FifoConsumeService#consumeIteratively FifoConsumeService.consumeIteratively} 的业务 Future 完成 → 本方法 → {@link MessageViewImpl#incrementAndGetDeliveryAttempt() MessageViewImpl.incrementAndGetDeliveryAttempt} → {@link ConsumeService#consume(MessageView, Duration) ConsumeService.consume} 安排一次延迟业务；保持原缓存项和凭据登记，不向 Broker 登记这次次数。
     *  </li>
     *  <li>业务成功/最终失败：本方法发起 Ack 或转死信再 Ack；结果成功回调先 {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache}（含本地通知），再完成 eraseFifoMessageFuture，{@link FifoConsumeService#consumeIteratively FifoConsumeService.consumeIteratively} 此后才取得 Iterator 的下一条。
     *  </li>
     *  </ol>
     *  结果请求临时失败等待同一个请求 Future 的重试；终止异常不在此成功释放，而是交给 FifoConsumeService 的异常回调统一释放当前及尚未提交的视图。
     */
    @Override
    public ListenableFuture<Void> eraseFifoMessage(
            MessageView messageView, ConsumeResult consumeResult) {
        int attempt = messageView.getDeliveryAttempt();
        if (consumeResult == ConsumeResult.FAILURE
                && attempt < consumer.getTopicRouteData().getMaxAttempts()) {
            Duration retryDelay = consumer.getTopicRouteData().getRetryDelay();
            int nextAttempt = ((MessageViewImpl) messageView).incrementAndGetDeliveryAttempt();
            log.info(
                    "SDK_FIFO_RETRY_SCHEDULED messageId={} nextAttempt={} delayMillis={}",
                    messageView.getMessageId(),
                    nextAttempt,
                    retryDelay.toMillis());
            ListenableFuture<ConsumeResult> consumeResultFuture =
                    consumer.getConsumeService().consume(messageView, retryDelay);
            return Futures.transformAsync(
                    consumeResultFuture,
                    consumeResult1 -> eraseFifoMessage(messageView, consumeResult1),
                    MoreExecutors.directExecutor());
        }
        ListenableFuture<Void> resultRequestFuture =
                consumeResult == ConsumeResult.SUCCESS
                        ? ackMessage(messageView)
                        : forwardToDeadLetterQueue(messageView);
        SettableFuture<Void> eraseFifoMessageFuture = SettableFuture.create();
        Futures.addCallback(
                resultRequestFuture,
                new FutureCallback<Void>() {
                    @Override
                    public void onSuccess(Void ignored) {
                        try {
                            evictCache(messageView);
                            eraseFifoMessageFuture.set(null);
                        } catch (Throwable throwable) {
                            eraseFifoMessageFuture.setException(throwable);
                        }
                    }

                    @Override
                    public void onFailure(Throwable throwable) {
                        eraseFifoMessageFuture.setException(throwable);
                    }
                },
                MoreExecutors.directExecutor());
        return eraseFifoMessageFuture;
    }

    // ==================== Ack 请求与临时通信重试 ====================

    /**
     * 对应上游 ackMessage；请求由消费者异步接口交给工作线程，不阻塞当前回调线程。
     */
    private ListenableFuture<Void> ackMessage(MessageView messageView) {
        SettableFuture<Void> ackMessageFuture = SettableFuture.create();
        ackMessage(messageView, 1, ackMessageFuture);
        return ackMessageFuture;
    }

    /**
     * 成功或永久失败完成同一个请求 Future，临时失败只安排本请求重试。
     * <p>
     * TODO:
     *  <ol>
     *  <li>创建根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} 的消费链 → {@link ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} 或 {@link ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage} 的成功结果 → ackMessage(messageView) 新建一个 SettableFuture，再进入本重载；不是为每次网络重试重新执行监听器。
     *  </li>
     *  <li>本次请求 {@link PushConsumerImpl#ackMessage PushConsumerImpl.ackMessage} 的 Future 成功时 set(null)；临时故障只记录诊断并经 ackMessageLater 安排下次请求，外层 ackMessageFuture 继续 pending。
     *  </li>
     *  <li>不可继续的请求异常或 Later 调度被拒绝时 setException；正常/FIFO 的上层结果回调在该 Future 结束后，按各自策略释放缓存或停止串行推进。
     *  </li>
     *  </ol>
     *  回调可能在完成线程中内联执行。此处的 attempt 是结果 RPC 的请求轮数，不修改 MessageView.deliveryAttempt、缓存成员或 Broker 消费次数。
     */
    private void ackMessage(
            MessageView messageView, int attempt, SettableFuture<Void> ackMessageFuture) {
        try {
            ListenableFuture<Void> rpcFuture = consumer.ackMessage(messageView);
            Futures.addCallback(
                    rpcFuture,
                    new FutureCallback<Void>() {
                        @Override
                        public void onSuccess(Void ignored) {
                            ackMessageFuture.set(null);
                        }

                        @Override
                        public void onFailure(Throwable throwable) {
                            if (throwable instanceof ProxyTimeoutException) {
                                log.warn(
                                        "SDK_RESULT_RPC_RETRY group={} messageId={} rpc={} requestAttempt={} delayMillis={}",
                                        consumer.getConsumerGroup(),
                                        messageView.getMessageId(),
                                        "AckMessage",
                                        attempt,
                                        consumer.getTopicRouteData().getRetryDelay().toMillis());
                                consumer.recordFailure(throwable);
                                ackMessageLater(messageView, attempt + 1, ackMessageFuture);
                            } else {
                                ackMessageFuture.setException(throwable);
                            }
                        }
                    },
                    MoreExecutors.directExecutor());
        } catch (Throwable throwable) {
            ackMessageFuture.setException(throwable);
        }
    }

    /**
     * 对应上游 ackMessageLater；到期只发起一次异步请求，阻塞网络调用由共享工作池执行。
     */
    private void ackMessageLater(
            MessageView messageView, int attempt, SettableFuture<Void> ackMessageFuture) {
        try {
            consumer.getScheduler()
                    .schedule(
                            () -> ackMessage(messageView, attempt, ackMessageFuture),
                            consumer.getTopicRouteData().getRetryDelay().toNanos(),
                            TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException rejectedExecutionException) {
            ackMessageFuture.setException(rejectedExecutionException);
        }
    }

    // ==================== 普通失败后的 Broker 重试安排 ====================

    /**
     * 对应上游 nackMessage；本例通过 changeInvisibleDuration 表达固定间隔后的重新领取。
     */
    private ListenableFuture<Void> nackMessage(MessageView messageView) {
        SettableFuture<Void> changeInvisibleDurationFuture = SettableFuture.create();
        changeInvisibleDuration(messageView, 1, changeInvisibleDurationFuture);
        return changeInvisibleDurationFuture;
    }

    /**
     * 对应上游失败后修改不可见期的职责；此处统一使用 Topic 路由的 retryDelay，attempt 仅记录本次结果请求的网络重试轮数。
     * <p>
     * TODO:
     *  <ol>
     *  <li>创建根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} 普通消费链 → {@link StandardConsumeService#consume StandardConsumeService.consume} → {@link ConsumeTask#call() ConsumeTask.call} 返回 FAILURE → {@link ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} → nackMessage 新建结果 Future，再进入本重载。
     *  </li>
     *  <li>{@link PushConsumerImpl#changeInvisibleDuration PushConsumerImpl.changeInvisibleDuration} 完成一次延期 RPC 后，结果成功则 set(null)；临时故障安排 changeInvisibleDurationLater 并保留同一个 pending Future，终止错误/调度拒绝则 setException。
     *  </li>
     *  </ol>
     *  结果 Future 尚未结束时继续占缓存；终结后 {@link ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} 的回调调用 {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache}，再撤销原凭据登记。真正再次执行业务要等下一次领取，当前方法不本地重跑监听器。
     */
    private void changeInvisibleDuration(
            MessageView messageView,
            int attempt,
            SettableFuture<Void> changeInvisibleDurationFuture) {
        try {
            ListenableFuture<Void> rpcFuture = consumer.changeInvisibleDuration(messageView);
            Futures.addCallback(
                    rpcFuture,
                    new FutureCallback<Void>() {
                        @Override
                        public void onSuccess(Void ignored) {
                            changeInvisibleDurationFuture.set(null);
                        }

                        @Override
                        public void onFailure(Throwable throwable) {
                            if (throwable instanceof ProxyTimeoutException) {
                                log.warn(
                                        "SDK_RESULT_RPC_RETRY group={} messageId={} rpc={} requestAttempt={} delayMillis={}",
                                        consumer.getConsumerGroup(),
                                        messageView.getMessageId(),
                                        "ChangeInvisibleDuration",
                                        attempt,
                                        consumer.getTopicRouteData().getRetryDelay().toMillis());
                                consumer.recordFailure(throwable);
                                changeInvisibleDurationLater(
                                        messageView, attempt + 1, changeInvisibleDurationFuture);
                            } else {
                                changeInvisibleDurationFuture.setException(throwable);
                            }
                        }
                    },
                    MoreExecutors.directExecutor());
        } catch (Throwable throwable) {
            changeInvisibleDurationFuture.setException(throwable);
        }
    }

    /**
     * 对应上游 changeInvisibleDurationLater，不重新执行已失败的监听器。
     */
    private void changeInvisibleDurationLater(
            MessageView messageView,
            int attempt,
            SettableFuture<Void> changeInvisibleDurationFuture) {
        try {
            consumer.getScheduler()
                    .schedule(
                            () ->
                                    changeInvisibleDuration(
                                            messageView, attempt, changeInvisibleDurationFuture),
                            consumer.getTopicRouteData().getRetryDelay().toNanos(),
                            TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException rejectedExecutionException) {
            changeInvisibleDurationFuture.setException(rejectedExecutionException);
        }
    }

    // ==================== FIFO 最终失败后的死信请求 ====================

    /**
     * 对应上游 forwardToDeadLetterQueue；当前 Broker 需要 SDK 随后显式确认原领取。
     */
    private ListenableFuture<Void> forwardToDeadLetterQueue(MessageView messageView) {
        SettableFuture<Void> deadLetterFuture = SettableFuture.create();
        forwardToDeadLetterQueue(messageView, 1, deadLetterFuture);
        return deadLetterFuture;
    }

    /**
     * 两个 RPC 的组合由消费者通信边界实现，本方法只等待这个结果。
     * <p>
     * TODO:
     *  <ol>
     *  <li>创建根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} FIFO 消费链 → {@link FifoConsumeService#consume FifoConsumeService.consume} → {@link FifoConsumeService#consumeIteratively FifoConsumeService.consumeIteratively} → {@link ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage} 判断最终失败 → 新建 deadLetterFuture，再进入本重载。
     *  </li>
     *  <li>{@link PushConsumerImpl#forwardMessageToDeadLetterQueue PushConsumerImpl.forwardMessageToDeadLetterQueue} 把保存死信和 Ack 放在同一结果任务内；只有两步均成功，当前回调才 set(null)。临时失败经 forwardToDeadLetterQueueLater 重试这组请求，Future 保持 pending，不重复调用业务。
     *  </li>
     *  <li>终止错误/重试调度被拒绝时 setException → {@link FifoConsumeService#consumeIteratively FifoConsumeService.consumeIteratively} 的异常回调释放当前及尚未提交项，不宣称未确认消息已经处理成功。
     *  </li>
     *  </ol>
     *  死信保存与 Ack 是两个可部分成功的请求，不是一个跨网络事务。重发请求沿原链处理已有结果，不增加 FIFO 本地尝试次数。
     */
    private void forwardToDeadLetterQueue(
            MessageView messageView, int attempt, SettableFuture<Void> deadLetterFuture) {
        try {
            ListenableFuture<Void> rpcFuture =
                    consumer.forwardMessageToDeadLetterQueue(messageView);
            Futures.addCallback(
                    rpcFuture,
                    new FutureCallback<Void>() {
                        @Override
                        public void onSuccess(Void ignored) {
                            deadLetterFuture.set(null);
                        }

                        @Override
                        public void onFailure(Throwable throwable) {
                            if (throwable instanceof ProxyTimeoutException) {
                                log.warn(
                                        "SDK_RESULT_RPC_RETRY group={} messageId={} rpc={} requestAttempt={} delayMillis={}",
                                        consumer.getConsumerGroup(),
                                        messageView.getMessageId(),
                                        "ForwardMessageToDeadLetterQueue",
                                        attempt,
                                        consumer.getTopicRouteData().getRetryDelay().toMillis());
                                consumer.recordFailure(throwable);
                                forwardToDeadLetterQueueLater(
                                        messageView, attempt + 1, deadLetterFuture);
                            } else {
                                deadLetterFuture.setException(throwable);
                            }
                        }
                    },
                    MoreExecutors.directExecutor());
        } catch (Throwable throwable) {
            deadLetterFuture.setException(throwable);
        }
    }

    /**
     * 对应上游 forwardToDeadLetterQueueLater；重复请求不重新调用监听器。
     */
    private void forwardToDeadLetterQueueLater(
            MessageView messageView, int attempt, SettableFuture<Void> deadLetterFuture) {
        try {
            consumer.getScheduler()
                    .schedule(
                            () -> forwardToDeadLetterQueue(messageView, attempt, deadLetterFuture),
                            consumer.getTopicRouteData().getRetryDelay().toNanos(),
                            TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException rejectedExecutionException) {
            deadLetterFuture.setException(rejectedExecutionException);
        }
    }

    // ==================== 缓存释放、关闭与观测 ====================

    /**
     * 本地移除与续期登记释放，不删除 Broker 正文；在缓存锁外通知等待者。
     *
     * TODO:
     *  <ol>
     *  <li>先 {@link ReceiptHandleManager#remove ReceiptHandleManager.remove} 删除原凭据映射，再在本队列锁内 remove 缓存、按实际移除结果扣字节；最后退出锁后调用 {@link PushConsumerImpl#onMessageReleased() PushConsumerImpl.onMessageReleased}。
     *  </li>
     *  <li>普通消费的结果回调、任务异常回调，FIFO 的最终结果/异常回调以及 {@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} → {@link ProcessQueueImpl#drop() ProcessQueueImpl.drop} 都会调用本方法；完整根链见 {@link ProcessQueueImpl#handle2Message ProcessQueueImpl.handle2Message}，不是仅监听器成功才会触发。
     *  </li>
     *  </ol>
     *  同一视图重复释放不会重复扣字节，但仍可能再次通知等待者；这不表示 SDK 重复确认了 Broker。
     */
    @Override
    public void evictCache(MessageView messageView) {
        // 1. 移除续期登记，并扣减本地缓存；此处不删除 Broker 保存的消息正文。
        consumer.getReceiptHandleManager().remove(messageView.getReceiptHandle());
        synchronized (this) {
            MessageView removedMessageView = handle2Message.remove(messageView.getReceiptHandle());
            if (removedMessageView != null) {
                cachedBytes -= removedMessageView.getMessage().getBodySize();
                log.info(
                        "SDK_MESSAGE_RELEASED group={} queue={} offset={} messageId={} cachedCount={} cachedBytes={}",
                        consumer.getConsumerGroup(),
                        mq,
                        messageView.getReceiptHandle().getOffset(),
                        messageView.getMessageId(),
                        handle2Message.size(),
                        cachedBytes);
            }
        }

        // 2. 通知接收循环和关闭等待方：已有缓存空间释放，可以继续领取或结束关闭。
        consumer.onMessageReleased();
    }

    /**
     * 本消费者线程退出后清理剩余缓存，不向 Broker 发送确认。
     */
    @Override
    public void drop() {
        dropped = true;
        List<MessageView> messageViewList;
        synchronized (this) {
            messageViewList = List.copyOf(handle2Message.values());
        }
        messageViewList.forEach(this::evictCache);
    }

    @Override
    public synchronized long getCachedMessageCount() {
        return handle2Message.size();
    }

    @Override
    public synchronized long getCachedMessageBytes() {
        return cachedBytes;
    }
}
