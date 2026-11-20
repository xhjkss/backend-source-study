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

import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.client.java.message.MessageViewImpl;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.MessageView;

import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.Callable;
import java.util.function.Consumer;

/**
 * ConsumeTask
 *
 * @author XJks
 * @description 执行一次应用监听器调用，返回一次业务结果，不安排线程、确认或缓存释放。
 * <p>对应 {@link org.apache.rocketmq.client.java.impl.consumer.ConsumeTask#call()}；
 * 本例删除 MessageInterceptor 前后钩子，保留直接日志和诊断上报。
 * {@link ConsumeService#consume(MessageView)} 负责提交本任务，
 * {@link ProcessQueueImpl#eraseMessage} 和 {@link ProcessQueueImpl#eraseFifoMessage} 处理业务结果。
 * TODO:call 返回只表示本次业务执行结束，不表示 Broker 已确认，更不表示 FIFO 可以开始下一条。
 *  FIFO 仍需等待 ProcessQueueImpl 的结果处理 Future。
 */
@Slf4j
public final class ConsumeTask implements Callable<ConsumeResult> {
    /**
     * 当前客户端身份，用于将并发日志关联到消费者实例。
     */
    private final String clientId;

    /**
     * 当前订阅消费组。
     */
    private final String consumerGroup;

    /**
     * 应用实现的同步业务回调。
     */
    private final MessageListener messageListener;

    /**
     * 本次业务执行使用的消息视图；本地重试仍使用同一视图。
     */
    private final MessageViewImpl messageView;

    /**
     * 本例直接诊断回调，替代未引入的监控钩子，不负责消费策略。
     */
    private final Consumer<Throwable> failureConsumer;

    /**
     * 只接收一次业务执行需要的输入，不取得 Broker 或线程调度能力。
     */
    ConsumeTask(
            String clientId,
            String consumerGroup,
            MessageListener messageListener,
            MessageViewImpl messageView,
            Consumer<Throwable> failureConsumer) {
        this.clientId = clientId;
        this.consumerGroup = consumerGroup;
        this.messageListener = messageListener;
        this.messageView = messageView;
        this.failureConsumer = failureConsumer;
    }

    /**
     * 对应上游 call：调用监听器，业务异常转为 FAILURE，并保留原始诊断。
     * <p>
     * TODO:本方法只修改当前 MessageViewImpl 的本次诊断并调用监听器，不写队列缓存、凭据 Map 或 Broker 进度。
     *   调用顺序是先清空 consumeThrowable，再调用 {@link MessageListener#consume(MessageView) MessageListener.consume}；失败时保存诊断并报告 {@link PushConsumerImpl#recordFailure PushConsumerImpl.recordFailure}，最后正常返回 FAILURE，后续策略由 ProcessQueueImpl 决定。
     */
    @Override
    public ConsumeResult call() {
        // 1. 每次尝试单独记录；本地重试不创建新消息或新的领取凭据。
        messageView.setConsumeThrowable(null);
        log.info(
                "SDK_LISTENER_START clientId={} group={} messageId={} attempt={}",
                clientId,
                consumerGroup,
                messageView.getMessageId(),
                messageView.getDeliveryAttempt());
        ConsumeResult consumeResult;
        try {
            consumeResult = messageListener.consume(messageView);
            if (consumeResult == ConsumeResult.SUCCESS) {
                return consumeResult;
            }
            messageView.setConsumeThrowable(
                    new IllegalStateException("监听器未返回 SUCCESS: " + consumeResult));
        } catch (Throwable throwable) {
            if (throwable instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            messageView.setConsumeThrowable(throwable);
        }

        // 2. 只报告本次业务失败并返回结果；确认、重试和释放由 ProcessQueueImpl 决定。
        log.info(
                "SDK_LISTENER_FAILED group={} messageId={} attempt={} reasonType={}",
                consumerGroup,
                messageView.getMessageId(),
                messageView.getDeliveryAttempt(),
                messageView.getConsumeThrowable().getClass().getSimpleName());
        failureConsumer.accept(
                new IllegalStateException(
                        "监听器处理失败: " + messageView.getMessageId(),
                        messageView.getConsumeThrowable()));
        return ConsumeResult.FAILURE;
    }
}
