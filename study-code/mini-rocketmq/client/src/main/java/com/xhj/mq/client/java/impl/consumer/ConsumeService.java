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
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.client.java.message.MessageViewImpl;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.MessageView;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * ConsumeService
 *
 * @author XJks
 * @description 创建并立即或延迟提交单次业务任务；子类组织普通或 FIFO 批次。
 * <p>类与三个 consume 入口对应 {@link org.apache.rocketmq.client.java.impl.consumer.ConsumeService}。
 * 业务结果仍是 {@link ConsumeResult}；本类不执行 Ack 或缓存释放。
 * <p>延迟调度仍采用上游 ListeningExecutorService、SettableFuture 与结果回调，
 * 本例补全提交拒绝的异常完成，避免缓存等待一个永远不结束的业务 Future。
 */
public abstract class ConsumeService {
    /**
     * 客户端日志身份。
     */
    protected final String clientId;

    /**
     * 当前消费组。
     */
    protected final String consumerGroup;

    /**
     * 应用业务回调。
     */
    private final MessageListener messageListener;

    /**
     * 本例续期适配：业务开始前校验当前凭据，不将校验异常当成监听器失败。
     */
    private final ReceiptHandleManager receiptHandleManager;

    /**
     * 由 PushConsumerImpl 创建和关闭的业务执行器。
     */
    private final ExecutorService consumeWorkerExecutor;

    /**
     * 共享定时调度器；这里只负责到期后提交业务任务。
     */
    private final ScheduledExecutorService consumerTimer;

    /**
     * 本例保留的直接错误上报，不是业务失败策略。
     */
    protected final Consumer<Throwable> failureConsumer;

    /**
     * 依赖对应上游构造器，省略拦截器并保留本例诊断能力。
     */
    ConsumeService(
            String clientId,
            String consumerGroup,
            MessageListener messageListener,
            ReceiptHandleManager receiptHandleManager,
            ExecutorService consumeWorkerExecutor,
            ScheduledExecutorService consumerTimer,
            Consumer<Throwable> failureConsumer) {
        this.clientId = clientId;
        this.consumerGroup = consumerGroup;
        this.messageListener = messageListener;
        this.receiptHandleManager = receiptHandleManager;
        this.consumeWorkerExecutor = consumeWorkerExecutor;
        this.consumerTimer = consumerTimer;
        this.failureConsumer = failureConsumer;
    }

    // ==================== 批次编排与单次业务提交 ====================

    /**
     * 对应上游批次 consume；普通逐条提交，FIFO 按顺序等待结果处理。
     */
    public abstract void consume(ProcessQueue processQueue, List<MessageView> messageViewList);

    /**
     * 立即执行一次业务，Future 只表示监听器结果，不包含确认和缓存释放。
     */
    public ListenableFuture<ConsumeResult> consume(MessageView messageView) {
        return consume(messageView, Duration.ZERO);
    }

    /**
     * 对应上游带 delay 的 consume：立即提交或由定时器到期后提交同一种 ConsumeTask。
     * TODO:consumerTimer.schedule 只安排一次提交，不是周期执行，也不在定时线程调用监听器。
     * <p>
     * TODO:
     *  <ol>
     *  <li>首次提交根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} → {@link ProcessQueueImpl#onReceiveMessageResult ProcessQueueImpl.onReceiveMessageResult} → {@link StandardConsumeService#consume StandardConsumeService.consume} 或 {@link FifoConsumeService#consume FifoConsumeService.consume} → 本方法。立即分支向共享工作池提交 Callable；返回的 Future 表示本次业务尝试，不表示 Ack 或缓存释放。
     *  </li>
     *  <li>FIFO 再试根链：同一消费根链 → {@link ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage} → 本方法的 delay 分支；consumerTimer.schedule 到期只提交一次工作池任务，不直接调用监听器。
     *  </li>
     *  <li>工作池实际执行 Callable 时先查本地凭据估计，再 {@link ConsumeTask#call() ConsumeTask.call}；成功/业务 FAILURE 都正常完成 ConsumeResult Future。本地校验、任务提交或调度异常则使 Future 异常完成；延迟分支的外层 SettableFuture 转交工作池 Future 的结果。
     *  </li>
     *  </ol>
     *  每次重试创建新的 ConsumeTask/Future，但复用 MessageView、队列缓存和原凭据登记。业务 Future 完成后，还要由 {@link ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} 或 {@link ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage} 处理结果，缓存尚不一定释放。
     */
    public ListenableFuture<ConsumeResult> consume(MessageView messageView, Duration delay) {
        // 1. 装饰已有共享执行器，不创建另一套线程池；每次尝试创建一个 Callable。
        ListeningExecutorService listeningExecutorService =
                MoreExecutors.listeningDecorator(consumeWorkerExecutor);
        ConsumeTask consumeTask =
                new ConsumeTask(
                        clientId,
                        consumerGroup,
                        messageListener,
                        (MessageViewImpl) messageView,
                        failureConsumer);
        // 本例的凭据预检仍在工作线程执行、且在任务的业务 catch 之外；不改变上游任务的业务结果职责。
        Callable<ConsumeResult> validatedConsumeCallable =
                () -> {
                    receiptHandleManager.validateAndGetReceiptHandle(
                            messageView.getReceiptHandle());
                    return consumeTask.call();
                };
        if (delay.isZero() || delay.isNegative()) {
            try {
                return listeningExecutorService.submit(validatedConsumeCallable);
            } catch (RejectedExecutionException rejectedExecutionException) {
                return Futures.immediateFailedFuture(rejectedExecutionException);
            }
        }

        // 2. 延迟等待与业务执行分开；对外的 Future 接收之后那次业务的成功或异常结果。
        SettableFuture<ConsumeResult> consumeResultFuture = SettableFuture.create();
        try {
            consumerTimer.schedule(
                    () -> {
                        try {
                            ListenableFuture<ConsumeResult> submittedConsumeResultFuture =
                                    listeningExecutorService.submit(validatedConsumeCallable);
                            Futures.addCallback(
                                    submittedConsumeResultFuture,
                                    new FutureCallback<ConsumeResult>() {
                                        @Override
                                        public void onSuccess(ConsumeResult consumeResult) {
                                            consumeResultFuture.set(consumeResult);
                                        }

                                        @Override
                                        public void onFailure(Throwable throwable) {
                                            consumeResultFuture.setException(throwable);
                                        }
                                    },
                                    MoreExecutors.directExecutor());
                        } catch (RejectedExecutionException rejectedExecutionException) {
                            consumeResultFuture.setException(rejectedExecutionException);
                        }
                    },
                    delay.toNanos(),
                    TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException rejectedExecutionException) {
            consumeResultFuture.setException(rejectedExecutionException);
        }
        return consumeResultFuture;
    }
}
