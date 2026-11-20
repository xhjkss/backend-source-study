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

import com.google.common.util.concurrent.ListenableFuture;
import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageView;

/**
 * ProcessQueue
 *
 * @author XJks
 * @description 消费者中一个 Broker 队列对应的处理契约，实现类是 {@link ProcessQueueImpl}。
 * <p>对应 {@link org.apache.rocketmq.client.java.impl.consumer.ProcessQueue} 的核心接收、
 * 普通/FIFO 结果处理及缓存观测角色；不复制动态分配、损坏消息等未实现扩展。
 */
public interface ProcessQueue {
    /**
     * 本处理组件所属的 Broker 队列。
     */
    MessageQueue getMessageQueue();

    /**
     * 按缓存余量领取一批，登记后交给 ConsumeService，不在接收线程执行业务。
     */
    void receiveMessage() throws ClientException;

    /**
     * 普通消息的确认或失败后延期；不阻塞其他消息等待其完成。
     */
    void eraseMessage(MessageView messageView, ConsumeResult consumeResult);

    /**
     * FIFO 结果处理；调用方必须等它结束再推进同一顺序链。
     */
    ListenableFuture<Void> eraseFifoMessage(MessageView messageView, ConsumeResult consumeResult);

    /**
     * 当前仍占用缓存的消息数量。
     */
    long getCachedMessageCount();

    /**
     * 当前缓存正文总字节数。
     */
    long getCachedMessageBytes();

    /**
     * 停止使用并清理本地缓存，不向 Broker 确认这些消息。
     */
    void drop();

    /**
     * 本例异常退出的本地清理契约；对应实现中的缓存移除，不代表 Broker 已确认。
     */
    void evictCache(MessageView messageView);
}
