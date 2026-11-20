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
import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.MessageView;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;

/**
 * StandardConsumeService
 *
 * @author XJks
 * @description 普通与延迟消息独立提交，业务返回后交给 ProcessQueue 处理结果。
 * <p>对应 {@link org.apache.rocketmq.client.java.impl.consumer.StandardConsumeService#consume}：
 * consume(messageView) → 结果回调 → eraseMessage，不在服务内实现确认或重试策略。
 */
public final class StandardConsumeService extends ConsumeService {
    /**
     * 只接收上游消费服务所需资源及本例诊断回调。
     */
    StandardConsumeService(
            String clientId,
            String consumerGroup,
            MessageListener messageListener,
            ReceiptHandleManager receiptHandleManager,
            ExecutorService consumeWorkerExecutor,
            ScheduledExecutorService consumerTimer,
            Consumer<Throwable> failureConsumer) {
        super(
                clientId,
                consumerGroup,
                messageListener,
                receiptHandleManager,
                consumeWorkerExecutor,
                consumerTimer,
                failureConsumer);
    }

    /**
     * 普通模式不等待前一条消息的业务或确认。
     * <p>
     * TODO:根入口是 {@link PushConsumerImpl#start() PushConsumerImpl.start} → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} → {@link ProcessQueueImpl#onReceiveMessageResult ProcessQueueImpl.onReceiveMessageResult} → {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} 成功后调用本方法。
     *   每条视图各自提交业务，不等待前一条结果；正常业务 Future 完成进入 {@link ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage}，本地校验/任务提交异常则记录诊断并直接 {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache}。
     *   监听器返回 FAILURE 是正常结果，不走该任务异常分支；普通失败的再次执行业务要等 Broker 返回下一次领取。
     */
    @Override
    public void consume(ProcessQueue processQueue, List<MessageView> messageViewList) {
        // 1. 每条消息取得各自的单次业务 Future；执行器决定实际并发数量。
        for (MessageView messageView : messageViewList) {
            ListenableFuture<ConsumeResult> consumeResultFuture = consume(messageView);
            // 2. 业务结果交回缓存所属队列；directExecutor 表示在完成线程执行轻量衔接，不新建线程。
            Futures.addCallback(
                    consumeResultFuture,
                    new FutureCallback<ConsumeResult>() {
                        @Override
                        public void onSuccess(ConsumeResult consumeResult) {
                            processQueue.eraseMessage(messageView, consumeResult);
                        }

                        @Override
                        public void onFailure(Throwable throwable) {
                            failureConsumer.accept(throwable);
                            processQueue.evictCache(messageView);
                        }
                    },
                    MoreExecutors.directExecutor());
        }
    }
}
