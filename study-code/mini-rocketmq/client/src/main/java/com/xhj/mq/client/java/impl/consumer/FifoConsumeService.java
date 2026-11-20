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

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;

/**
 * FifoConsumeService
 *
 * @author XJks
 * @description 编排整批串行或批内分组并行；结果处理和本地重试由 ProcessQueueImpl 负责。
 * <p>对应 {@link org.apache.rocketmq.client.java.impl.consumer.FifoConsumeService#consume}、
 * {@link org.apache.rocketmq.client.java.impl.consumer.FifoConsumeService#consumeIteratively}。
 * 本例收到明确失败时停止当前顺序链，不让后续消息越过它，并释放尚未执行的本地缓存而不确认。
 */
public final class FifoConsumeService extends ConsumeService {
    /**
     * 只允许同批次不同消息组并行，不改变 Broker 对下一批的限制。
     */
    private final boolean enableFifoConsumeAccelerator;

    /**
     * 与普通模式共用资源，额外开关只控制 FIFO 批次的组织方式。
     */
    FifoConsumeService(
            String clientId,
            String consumerGroup,
            MessageListener messageListener,
            ReceiptHandleManager receiptHandleManager,
            ExecutorService consumeWorkerExecutor,
            ScheduledExecutorService consumerTimer,
            Consumer<Throwable> failureConsumer,
            boolean enableFifoConsumeAccelerator) {
        super(
                clientId,
                consumerGroup,
                messageListener,
                receiptHandleManager,
                consumeWorkerExecutor,
                consumerTimer,
                failureConsumer);
        this.enableFifoConsumeAccelerator = enableFifoConsumeAccelerator;
    }

    /**
     * 对应上游 consume：未加速整批串行，加速后按消息组分别推进。
     * <p>
     * TODO:
     *  <ol>
     *  <li>唯一正常接收根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} → {@link ProcessQueueImpl#onReceiveMessageResult ProcessQueueImpl.onReceiveMessageResult} 在 {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} 成功后调用本方法；接收顺序保存在传入 List 中，不从缓存 HashMap 取顺序。
     *  </li>
     *  <li>不开加速时只建一个 Iterator；开启时按 messageGroup 构造方法局部 LinkedHashMap，每组 List 按接收顺序加入，再各自调用 {@link FifoConsumeService#consumeIteratively FifoConsumeService.consumeIteratively}。这个 Map 不保存为服务字段，不因收到下一批继续追加。
     *  </li>
     *  </ol>
     *  Iterator/分组 List 被结果回调捕获，方法返回后仍可存活；各组分别推进，不同组可以并行，同一组并不拥有一个专用线程。
     *
     * TODO:
     *  <ol>
     *  <li>先分清两个身份：父类 {@link ConsumeService#consumerGroup} 是当前消费者所属的消费组；每条视图中的 {@link com.xhj.mq.model.message.Message#messageGroup Message.messageGroup} 是生产者指定的消息顺序键。一个消费组可以处理许多消息组。
     *  </li>
     *  <li>消息组不是此方法临时发明的字段：生产者构造 Message → 发送协议 Message.message_group → Broker 保存在原 Message 中 → 领取响应仍返回该字段 → SDK MessageViewImpl 中的 Message → {@link #getMessageGroupKey(MessageView)} 读取。
     *  </li>
     *  <li>启用 enableFifoConsumeAccelerator 且批次至少两条时，才创建方法局部 messageGroup2MessageViewList。key 是消息组字符串，value 只收集本批属于该组的原 MessageView 引用；不是 consumerGroup 到消费者的映射，也不复制消息正文。
     *  </li>
     *  <li>不开加速时直接让整个批次共用一个 Iterator；开启时每个消息组有自己的 List/Iterator，分别进入 {@link #consumeIteratively(ProcessQueue, java.util.Iterator)}。组内等待前一条完整结果，组间可共享工作池并行，不为每组专建一个线程。
     *  </li>
     *  </ol>
     *  此 Map 只组织当前 ProcessQueue 的这一个领取批次，不跨批缓存，也不能独自保证跨消费者顺序。默认开关在 ConsumerConfig 中为 false；Broker 的消费组/队列批次限制仍独立生效。
     */
    @Override
    public void consume(ProcessQueue processQueue, List<MessageView> messageViewList) {
        // 1. 不需要分组时直接使用同一个顺序推进方法。
        if (!enableFifoConsumeAccelerator || messageViewList.size() <= 1) {
            consumeIteratively(processQueue, messageViewList.iterator());
            return;
        }
        // 2. 保留每组在接收批次中的原有次序，不建立业务锁或新 Broker 队列。
        Map<String, List<MessageView>> messageGroup2MessageViewList = new LinkedHashMap<>();
        for (MessageView messageView : messageViewList) {
            String messageGroup = getMessageGroupKey(messageView);
            messageGroup2MessageViewList
                    .computeIfAbsent(messageGroup, key -> new ArrayList<>())
                    .add(messageView);
        }
        // 3. 每个组都使用相同的完成链，共享同一消费执行器。
        for (List<MessageView> groupMessageViewList : messageGroup2MessageViewList.values()) {
            consumeIteratively(processQueue, groupMessageViewList.iterator());
        }
    }

    /**
     * 对应上游 getMessageGroupKey；本例 FIFO 消息在发送时已要求非空分组。
     *
     * TODO:准确读取路径是 messageView → getMessage() → getMessageGroup()。
     *   这里取的是每条消息自己的顺序键，不是本消费服务的 consumerGroup。上游同名方法从 MessageViewImpl 读取消息组；本例内容保存在共享 Message 内，所以读取路径多这一层，不代表增加了第二种分组。
     */
    protected String getMessageGroupKey(MessageView messageView) {
        return messageView.getMessage().getMessageGroup();
    }

    /**
     * TODO:与上游一样先等待业务结果，再等待 eraseFifoMessage，而不是业务返回就推进。
     *  本例额外要求结果处理 Future 包含缓存释放通知；永久失败停止这条串行链。
     *
     * TODO:
     *  <ol>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的接收链 → {@link FifoConsumeService#consume FifoConsumeService.consume} → 本方法首次调用 next 取得一条，再创建业务 Future 和结果处理 Future；next 此时推进了 Iterator，但没有提前提交下一条业务。
     *  </li>
     *  <li>{@link ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage} 完整成功（含重试、确认和缓存释放）后，eraseFifoMessageFuture 的 onSuccess 再调用本方法，才取得并提交下一条。
     *  </li>
     *  <li>任一业务任务或最终结果异常走 onFailure，释放当前项和此 Iterator 剩余项的客户端缓存，不为未执行项发 Ack，也不继续此串行链。
     *  </li>
     *  </ol>
     *  directExecutor 不创建专用回调线程：Future 已结束时可在注册回调的线程执行，否则通常在完成 Future 的线程执行。顺序来自这条完成依赖，不来自 Iterator 的锁或单线程工作池。
     */
    protected void consumeIteratively(
            ProcessQueue processQueue, Iterator<MessageView> messageViewIterator) {
        if (!messageViewIterator.hasNext()) {
            return;
        }
        MessageView messageView = messageViewIterator.next();
        // 1. 第一个 Future 只覆盖当前一次业务，第二个覆盖结果处理及其中的本地重试。
        ListenableFuture<ConsumeResult> consumeResultFuture = consume(messageView);
        ListenableFuture<Void> eraseFifoMessageFuture =
                Futures.transformAsync(
                        consumeResultFuture,
                        consumeResult -> processQueue.eraseFifoMessage(messageView, consumeResult),
                        MoreExecutors.directExecutor());
        // 2. 上游的完成后推进保留；明确失败时保留 Broker 未确认状态，不继续调用下一条业务。
        Futures.addCallback(
                eraseFifoMessageFuture,
                new FutureCallback<Void>() {
                    @Override
                    public void onSuccess(Void ignored) {
                        consumeIteratively(processQueue, messageViewIterator);
                    }

                    @Override
                    public void onFailure(Throwable throwable) {
                        failureConsumer.accept(throwable);
                        processQueue.evictCache(messageView);
                        messageViewIterator.forEachRemaining(processQueue::evictCache);
                    }
                },
                MoreExecutors.directExecutor());
    }
}
