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

// Modified for this project (2026): client-owned receipt state, gRPC calls and Chinese teaching
// comments.

package com.xhj.mq.client.java.impl.consumer;

import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.java.exception.BadRequestException;
import com.xhj.mq.client.java.exception.ProxyTimeoutException;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.route.TopicRouteData;
import com.xhj.mq.protocol.Code;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * ReceiptHandleManager
 *
 * @author XJks
 * @description 保留客户端原凭据与续期后凭据的对应关系；此职责来自 RocketMQ Proxy，而非 Broker 存储层。
 * <p>对应 DefaultReceiptHandleManager 的续期和 AckMessageActivity 的凭据转换。 本地由 PushConsumer 的定时器调用
 * renewExpiringReceiptHandles；映射由此管理器的锁保护，网络请求不能借用远端 Broker 的锁。
 *
 * <p>此处是 Proxy 续期职责的客户端适配，并非上游 Java SDK 同名实现；本例不启动单独的 Proxy。
 *
 * <p>源码对照：{@code org.apache.rocketmq.proxy.service.receipt.DefaultReceiptHandleManager.renewMessage}。
 * <p>
 * TODO:用一条 5 字节消息对照两份 Map，以下都是一个步骤结束后的状态，不把两个锁下的修改当成同一个原子事务。
 *  <ol>
 *  <li>领取登记完成：{@link ProcessQueueImpl#handle2Message ProcessQueueImpl.handle2Message} 中是 receiptHandle1 → messageView1，cachedBytes=5；本管理器的 handle2Registration 中是 receiptHandle1 → 一份 {@link Registration}，该登记对象的 currentReceiptHandle 等于 receiptHandle1。
 *  </li>
 *  <li>定时续期成功：{@link Registration#currentReceiptHandle Registration.currentReceiptHandle} 变为 receiptHandle2，估计期限更新；两份 Map 的 key 和 messageView1.receiptHandle 仍为 receiptHandle1，cachedBytes 仍为 5。
 *  </li>
 *  <li>监听器返回 SUCCESS：只结束本次业务 Future；Ack 请求还未结束时，两份 Map 仍保留该消息。SDK 用 receiptHandle1 查出 receiptHandle2 交给 Broker 确认。
 *  </li>
 *  <li>Ack 成功后释放：先从 handle2Registration 删除 receiptHandle1，再从队列缓存删除 receiptHandle1 并减到 0 字节，最后通知接收/关闭等待方。FIFO 本地失败重试则先保留这两项，只改本地尝试和诊断，最终结果结束后才释放。
 *  </li>
 *  </ol>
 *  {@code messageView1} 的类型是 {@link com.xhj.mq.client.java.message.MessageViewImpl MessageViewImpl}，{@code receiptHandle1}/{@code receiptHandle2} 的类型都是 {@link ReceiptHandle}；它们是本 JVM 对象，不是 Broker 状态对象的共享引用。
 */
public final class ReceiptHandleManager {
    /**
     * 共享的客户端管理器，根据领取凭据定位状态校验和续期的目标地址。
     */
    private final ClientManager clientManager;

    /**
     * 此管理器所属消费者组。
     */
    private final String consumerGroup;

    /**
     * 同一次领取可申请自动续期的累计时长，单位为纳秒。
     */
    private final long maxRenewNanos;

    /**
     * 原凭据到当前凭据及登记时间；不是消息编号到业务对象。
     * <p>
     * TODO:
     *  <ol>
     *  <li>新增根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} → {@link ProcessQueueImpl#receiveMessage() ProcessQueueImpl.receiveMessage} → {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} → {@link ReceiptHandleManager#register ReceiptHandleManager.register}，以原凭据为 key 创建一份 Registration；随后才向 ProcessQueueImpl 缓存 Map 写入视图。
     *  </li>
     *  <li>续期根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} 注册周期任务 → 定时线程 {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} → {@link ReceiptHandleManager#renewExpiringReceiptHandles() ReceiptHandleManager.renewExpiringReceiptHandles} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#changeInvisibleDuration(String, ReceiptHandle, long) ClientManagerImpl.changeInvisibleDuration}；RPC 成功后修改已有 Registration 的 currentReceiptHandle/availableAtNanos，不增加或替换原 key。
     *  </li>
     *  <li>移除根链：{@link ProcessQueueImpl#handle2Message ProcessQueueImpl.handle2Message} 中的普通/FIFO 完成与任务异常链 → {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache} → {@link ReceiptHandleManager#remove ReceiptHandleManager.remove}；接收登记中途失败则 {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} 的 catch 直接 remove。
     *  </li>
     *  <li>关闭根链：{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 正常等到线程退出 → {@link ProcessQueueImpl#drop() ProcessQueueImpl.drop} 逐条 remove，再 {@link ReceiptHandleManager#clear() ReceiptHandleManager.clear} 清理余项；未启动就 close 的分支直接 clear。关闭超时的第一轮可能尚未 clear。
     *  </li>
     *  </ol>
     *  即使 autoRenew=false 也会登记，确认仍需找到当前凭据；该配置只跳过周期续期。所有访问由本管理器监视器保护；结果请求也持有这把锁，避免本消费者的续期在取凭据和发结果请求之间换掉它。时间自然经过、停止续期、监听器返回、本地次数递增都不自动删除成员。
     *  登记先改本 Map 再改队列缓存，释放也先改本 Map 再改缓存；两份 Map 不共用一把锁，不能把中途快照的成员数不同直接解释为丢消息。
     */
    private final Map<ReceiptHandle, Registration> handle2Registration = new HashMap<>();

    /**
     * 关闭超时后停止续期，但仍可校验迟到结果。
     * <p>
     * TODO:
     *  <ol>
     *  <li>构造时为 true；{@link PushConsumerImpl#start() PushConsumerImpl.start} 的线程启动失败分支，或 {@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 等待阶段异常 → {@link ReceiptHandleManager#stopRenewing() ReceiptHandleManager.stopRenewing} → 设为 false。
     *  </li>
     *  <li>后续定时线程仍有机会进入 {@link ReceiptHandleManager#renewExpiringReceiptHandles() ReceiptHandleManager.renewExpiringReceiptHandles}，但取得本管理器锁后会直接返回。{@link ReceiptHandleManager#clear() ReceiptHandleManager.clear} 只清 Map，不把这个标志恢复 true。
     *  </li>
     *  </ol>
     *  正常 close 在等待完整消息链时不会提前停止续期；false 既不取消正在执行的业务，也不向 Broker 确认消息。
     */
    private boolean renewing = true;

    /**
     * 创建管理器，不启动线程。
     */
    public ReceiptHandleManager(
            ClientManager clientManager, String consumerGroup, Duration maxRenewDuration) {
        this.clientManager = clientManager;
        this.consumerGroup = consumerGroup;
        this.maxRenewNanos = maxRenewDuration.toNanos();
        if (maxRenewNanos <= 0 || maxRenewNanos > Long.MAX_VALUE / 4) {
            throw new IllegalArgumentException("最大续期时间必须为合理正数");
        }
    }

    /**
     * 接收后登记，排队等待执行的消息也需要续期。
     */
    public void register(ReceiptHandle originalReceiptHandle) throws ClientException {
        synchronized (this) {
            String topic = originalReceiptHandle.getMessageQueue().getTopic();
            long invisibleDurationNanos =
                    clientManager.getTopicRouteData(topic).getInvisibleDuration().toNanos();
            handle2Registration.put(
                    originalReceiptHandle,
                    new Registration(
                            originalReceiptHandle,
                            clientManager.nanoTime(),
                            invisibleDurationNanos));
        }
    }

    /**
     * 从本地登记找到续期后的最新令牌，不查询服务端是否仍在不可见期。
     * <p>
     * TODO:
     *  结果请求使用本方法，再由 Broker 校验精确令牌。成功 Ack 的响应可能丢失；若先校验期限，
     *  Broker 会因消息已确认而拒绝，SDK 就发不出本应幂等的重复 Ack。纯查找不是重新授予领取权。
     *  执行业务前必须使用 {@link #validateAndGetReceiptHandle(ReceiptHandle)} 检查本地估计期限，而非证明远端仍有效。
     *
     * @param originalReceiptHandle 业务监听器收到的原领取凭据
     * @return 当前登记的最新凭据；登记已移除时抛失效异常
     * <p>
     * TODO:这里只读取登记中的当前凭据，不重新登记、不发送 RPC，也不因本地估计期限已过就阻挡幂等 Ack。
     *   业务执行前的本地期限检查由 {@link ReceiptHandleManager#validateAndGetReceiptHandle ReceiptHandleManager.validateAndGetReceiptHandle} 完成；两者都不是 Broker 当前有效性的证明。
     */
    public ReceiptHandle getReceiptHandle(ReceiptHandle originalReceiptHandle)
            throws ClientException {
        synchronized (this) {
            Registration registration = handle2Registration.get(originalReceiptHandle);
            if (registration == null) {
                throw new BadRequestException();
            }
            return registration.currentReceiptHandle;
        }
    }

    /**
     * 在业务执行前检查 SDK 本地的领取期限估计，再取得当前凭据；不增加服务端查询 RPC。
     * TODO:本地计时不是 Broker 的有效性证明。网络传输和排队耗时可能使估计偏晚，
     *  Broker 仍会在确认和调整不可见时间时校验真实期限；MQ 不保证过期业务绝不执行。
     */
    public ReceiptHandle validateAndGetReceiptHandle(ReceiptHandle originalReceiptHandle)
            throws ClientException {
        synchronized (this) {
            ReceiptHandle currentReceiptHandle = getReceiptHandle(originalReceiptHandle);
            Registration registration = handle2Registration.get(originalReceiptHandle);
            if (clientManager.nanoTime() >= registration.availableAtNanos) {
                throw new BadRequestException();
            }
            return currentReceiptHandle;
        }
    }

    /**
     * 扫描已登记的领取，剩余有效期不超过配置时长的一半时申请续期；累计期限从首次登记计算，不因续期重置。
     */
    public void renewExpiringReceiptHandles() throws ClientException {
        synchronized (this) {
            if (!renewing) {
                return;
            }
            ProxyTimeoutException firstTransientRpcException = null;
            for (Registration registration : handle2Registration.values()) {
                // 1. 对每条已登记领取计算累计续期额度；不能通过每次续期无限延长。
                long elapsed = clientManager.nanoTime() - registration.startedAt;
                long remainingRenewNanos = maxRenewNanos - elapsed;
                if (remainingRenewNanos <= 0) {
                    continue;
                }

                // 2. 根据本地计时判断续期时机；服务端通过同一个调整不可见时间接口复核领取身份。
                try {
                    ReceiptHandle currentReceiptHandle = registration.currentReceiptHandle;
                    long remainingInvisibleNanos =
                            registration.availableAtNanos - clientManager.nanoTime();
                    String topic = currentReceiptHandle.getMessageQueue().getTopic();
                    TopicRouteData topicRouteData = clientManager.getTopicRouteData(topic);
                    long renewalThresholdNanos =
                            topicRouteData.getInvisibleDuration().toNanos() / 2;
                    if (remainingInvisibleNanos <= renewalThresholdNanos) {
                        long invisibleDurationNanos =
                                Math.min(
                                        topicRouteData.getInvisibleDuration().toNanos(),
                                        remainingRenewNanos);
                        long requestStartedAtNanos = clientManager.nanoTime();
                        registration.currentReceiptHandle =
                                clientManager.changeInvisibleDuration(
                                        consumerGroup,
                                        currentReceiptHandle,
                                        invisibleDurationNanos);
                        // 从发起请求前计时，而不是响应返回后计时，避免把本次网络耗时额外算入续期。
                        registration.availableAtNanos =
                                requestStartedAtNanos + invisibleDurationNanos;
                    }
                } catch (BadRequestException expiredInvalidReceiptHandleException) {
                    if (expiredInvalidReceiptHandleException.getResponseCode()
                            != Code.INVALID_RECEIPT_HANDLE_VALUE) {
                        throw expiredInvalidReceiptHandleException;
                    }
                    // 已过期就不能复活；原业务线程即使继续执行也不能确认新的领取。
                } catch (ProxyTimeoutException transientRpcException) {
                    if (firstTransientRpcException == null) {
                        firstTransientRpcException = transientRpcException;
                    }
                }
            }

            // 本轮继续检查其他节点后，再统一报告第一个临时网络错误。
            if (firstTransientRpcException != null) {
                throw firstTransientRpcException;
            }
        }
    }

    /**
     * 完成确认、安排普通重试或丢弃过期结果后解除登记。
     */
    public void remove(ReceiptHandle originalReceiptHandle) {
        synchronized (this) {
            handle2Registration.remove(originalReceiptHandle);
        }
    }

    /**
     * 不再续期；未完成消息在 Broker 存活时会再次可见。
     */
    public void stopRenewing() {
        synchronized (this) {
            renewing = false;
        }
    }

    /**
     * 所有客户端线程退出后清理登记。
     */
    public void clear() {
        synchronized (this) {
            handle2Registration.clear();
        }
    }

    /**
     * 一次投递在本地 Proxy 适配层的登记，不暴露给业务。
     */
    private static final class Registration {
        /**
         * 当前有效凭据；客户端持有的原凭据保持不变。
         * <p>
         * TODO:
         *  <ol>
         *  <li>首次登记根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} → {@link ProcessQueueImpl#receiveMessage() ProcessQueueImpl.receiveMessage} → {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} → {@link ReceiptHandleManager#register ReceiptHandleManager.register} → Registration 构造器，初值等于消费者第一次收到的原凭据。
         *  </li>
         *  <li>替换根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} 注册周期任务 → {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} → {@link ReceiptHandleManager#renewExpiringReceiptHandles() ReceiptHandleManager.renewExpiringReceiptHandles} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#changeInvisibleDuration(String, ReceiptHandle, long) ClientManagerImpl.changeInvisibleDuration} 返回替代凭据后赋值；请求抛异常时这次赋值不执行。
         *  </li>
         *  </ol>
         *  赋值仍在 ReceiptHandleManager 锁内；不会改 handle2Registration 的 key、MessageView.receiptHandle 或 ProcessQueueImpl 缓存键。结果请求取此字段，监听器一直保留原视图。
         */
        private ReceiptHandle currentReceiptHandle;

        /**
         * 首次登记时间，限定累计续期时长。
         * <p>
         * TODO:
         *  <ol>
         *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 接收链 → {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} → {@link ReceiptHandleManager#register ReceiptHandleManager.register} → Registration 构造器，用 ClientManager.nanoTime 的登记时刻赋值一次。
         *  </li>
         *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 的周期任务 → {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} → {@link ReceiptHandleManager#renewExpiringReceiptHandles() ReceiptHandleManager.renewExpiringReceiptHandles} 每轮只读取它，计算累计可续额度；RPC 续期成功也不重置它。
         *  </li>
         *  </ol>
         *  这是本 JVM 单调时钟起点，不是 Broker 首次领取的时刻，不作为绝对值跨网络传输；本条登记 remove 后才结束这次累计计时。
         */
        private final long startedAt;

        /**
         * SDK 估计的当前不可见期限，使用本 JVM 单调时钟；不是远端 Broker 的绝对时间。
         * <p>
         * TODO:
         *  <ol>
         *  <li>首次登记根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} 接收链 → {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} → {@link ReceiptHandleManager#register ReceiptHandleManager.register} → Registration 构造器，设为 startedAt + Topic 路由给出的不可见时长。
         *  </li>
         *  <li>更新根链：{@link PushConsumerImpl#start() PushConsumerImpl.start} 周期任务 → {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} → {@link ReceiptHandleManager#renewExpiringReceiptHandles() ReceiptHandleManager.renewExpiringReceiptHandles}，发请求前记录 requestStartedAtNanos；{@link com.xhj.mq.client.java.impl.ClientManagerImpl#changeInvisibleDuration(String, ReceiptHandle, long) ClientManagerImpl.changeInvisibleDuration} 成功后设为该请求起点 + 本次申请时长。
         *  </li>
         *  <li>读取链：工作线程 {@link ConsumeService#consume(com.xhj.mq.model.message.MessageView, Duration) ConsumeService.consume} 内的本地校验，以及定时线程 {@link ReceiptHandleManager#renewExpiringReceiptHandles() ReceiptHandleManager.renewExpiringReceiptHandles} 的半租期判断；时间经过只改变比较结果，不会自动修改本字段或删除登记。
         *  </li>
         *  </ol>
         *  只用于 SDK 估计调度和已知过期检查；首次网络返回/排队可能让估计偏晚，不能证明服务端仍认可该凭据。响应超时也不能据此认定 Broker 一定未续期，最终由服务端校验。
         */
        private long availableAtNanos;

        /**
         * 保存本次领取的起点和本地期限。
         */
        private Registration(
                ReceiptHandle currentReceiptHandle, long startedAt, long invisibleDurationNanos) {
            this.currentReceiptHandle = currentReceiptHandle;
            this.startedAt = startedAt;
            this.availableAtNanos = startedAt + invisibleDurationNanos;
        }
    }
}
