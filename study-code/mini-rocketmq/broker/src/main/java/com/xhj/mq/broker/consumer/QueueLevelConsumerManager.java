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

package com.xhj.mq.broker.consumer;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.model.message.MessageQueue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongPredicate;

/**
 * QueueLevelConsumerManager
 *
 * @author XJks
 * @description 按消费者组和队列记录 FIFO 当前批次的偏移，帮助 Broker 判断能否安排下一批。
 * <p>Broker 持有一个本管理器，内部按消费组和队列分别记录。{@link #update(String, MessageQueue, List)} 只登记批次成员，
 * 不保存消息正文、确认标记或领取期限；这些逐条状态由 {@link BrokerController} 管理。
 * {@link #checkBlock(String, MessageQueue, LongPredicate)} 通过调用方提供的判断函数回查每个偏移的实时状态。
 * <p>本地以偏移列表代替上游确认位图，保留 RocketMQ QueueLevelConsumerManager 的批次约束思路。
 * 所有方法由持有 Broker 锁的调用方执行，本类不另外创建队列锁。
 */
public final class QueueLevelConsumerManager {
    /**
     * 消费组到队列及当前批次的消息偏移列表；外层键为消费组。
     * 例如队列 Q 对应 [0, 1]，表示本批次包含 Q 的第 0、1 条记录，不表示它们都未确认。
     * TODO:
     *  <ol>
     *  <li>构造：{@link com.xhj.mq.broker.BrokerController#BrokerController(com.xhj.mq.config.BrokerConfig, java.util.function.LongSupplier, java.util.function.LongSupplier)}
     *  → 创建本管理器与空 Map，不从 BrokerState 读回旧批次。
     *  </li>
     *  <li>唯一更新请求：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueLevelConsumerManager()}
     *  → {@link com.xhj.mq.broker.consumer.QueueLevelConsumerManager#update}
     *  → computeIfAbsent(group) 后 put(Q,List.copyOf(offsetList))。
     *  </li>
     *  <li>唯一正常清理 API：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → {@link com.xhj.mq.broker.consumer.QueueLevelConsumerManager#clear()}
     *  → 本 Map.clear。
     *  </li>
     *  </ol>
     *  更新条件是 FIFO 且 batchOffsetList 非空，可包含正常返回消息，也可包含死信收尾失败的阻挡项；返回零条不代表这个 List 一定为空。
     *  直接 Ack、续期、心跳和时间经过不写此 Map。下一次 Receive 在 checkBlock 中通过传入的 lambda 回查 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 与 {@link com.xhj.mq.model.store.MessageConsumeProgress} 是否仍有效占用。
     *  例如 [0,1] 在分别 Ack 0、Ack 1 后仍为 [0,1]；之后成功领取 2、3 才替换为 [2,3]。重启为空表而非恢复这个 List。
     */
    private final Map<String, Map<MessageQueue, List<Long>>> group2QueueBatchMap = new HashMap<>();

    /**
     * Broker 通过 isActive 查询批次成员是否仍被有效领取占用；只要一条仍被占用，就暂不安排下一批。
     * 全部解除占用后允许 Broker 重新扫描队列；过期的未确认记录仍需重新领取，不会自动变成已确认。
     * TODO:
     *  <ol>
     *  <li>只读调用链：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link #checkBlock}
     *  → 调用捕获 deliveryStateList/now 的 LongPredicate
     *  → {@link com.xhj.mq.broker.BrokerController#isDeliveryActive}。
     *  </li>
     *  </ol>
     *  本方法不删除偏移；Ack/续期改变 {@link com.xhj.mq.model.consumer.MessageDeliveryState} 与 {@link com.xhj.mq.model.store.MessageConsumeProgress}，时间经过改变判断结果，均由这次回查观察。
     */
    public boolean checkBlock(
            String group, MessageQueue messageQueue, LongPredicate deliveryActivePredicate) {
        return group2QueueBatchMap
                .getOrDefault(group, Map.of())
                .getOrDefault(messageQueue, List.of())
                .stream()
                .anyMatch(deliveryActivePredicate::test);
    }

    /**
     * 保存本次领取或正在转死信的偏移；死信请求失败的记录仍须阻挡下一批。
     * TODO:
     *  <ol>
     *  <li>唯一生产调用链：{@link com.xhj.mq.proxy.grpc.v2.consumer.ReceiveMessageActivity#receiveMessage}
     *  → {@link com.xhj.mq.broker.processor.PopMessageProcessor#receiveMessage(String, com.xhj.mq.model.message.MessageQueue, int, long)}
     *  → {@link com.xhj.mq.broker.BrokerController#getQueueLevelConsumerManager()}
     *  → {@link com.xhj.mq.broker.consumer.QueueLevelConsumerManager#update}；FIFO 且本轮偏移 List 非空才调用。
     *  </li>
     *  </ol>
     *  put 覆盖当前 group/Q 批次，不对全部历史偏移一直追加。
     */
    public void update(String group, MessageQueue messageQueue, List<Long> offsetList) {
        group2QueueBatchMap
                .computeIfAbsent(group, key -> new HashMap<>())
                .put(messageQueue, List.copyOf(offsetList));
    }

    /**
     * 关闭 Broker 后释放批次记录。
     * TODO:
     *  <ol>
     *  <li>调用链：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → {@link com.xhj.mq.broker.consumer.QueueLevelConsumerManager#clear()}
     *  → 清空本进程批次表。
     *  </li>
     *  </ol>
     *  不清除已保存消息，不会把新的空表作为磁盘进度保存。
     */
    public void clear() {
        group2QueueBatchMap.clear();
    }
}
