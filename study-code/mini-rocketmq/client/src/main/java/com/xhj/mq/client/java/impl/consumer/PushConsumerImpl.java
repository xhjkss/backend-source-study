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

// Modified for this project (2026): gRPC clientManager boundary, reduced state and Chinese teaching
// comments.

package com.xhj.mq.client.java.impl.consumer;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.java.exception.BadRequestException;
import com.xhj.mq.client.java.exception.ProxyTimeoutException;
import com.xhj.mq.client.java.impl.ClientImpl;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.message.MessageViewImpl;
import com.xhj.mq.config.ConsumerConfig;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.route.TopicRouteData;
import com.xhj.mq.protocol.Code;

import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * PushConsumerImpl
 *
 * @author XJks
 * @description 组装接收线程、消费线程池和定时器；应用只提供监听器，不手工轮询 consumeNext。
 * <p>对应 SDK PushConsumerImpl/ProcessQueueImpl，网络实现通过 gRPC 接收消息。 构造不启动本消费者的接收/业务/定时线程；路由查询可能使用共享 RPC 网络线程。关闭等待完整消息处理链是本地适配，不照搬 SDK
 * 的固定睡眠收尾。
 * <p>Topic 是本消费者的订阅范围，{@link ClientManager} 可以同时服务其他 Topic 的生产者和消费者。
 * 本消费者独占唤醒队列、缓存、接收线程、工作线程池和定时器；关闭本消费者不关闭共享通信客户端。
 *
 * <p>源码对照：上游 PushConsumerImpl 选择消费服务并管理 ProcessQueue；本例保留这些职责，
 * 保留 API/实现分离、消费服务选择和 ProcessQueueImpl 持有关系；独立接收循环适配当前同步 gRPC，
 * 不复制动态队列分配。
 *
 *
 * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.consumer.PushConsumerImpl#startUp() PushConsumerImpl.startUp}。
 * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.consumer.PushConsumerImpl#createConsumeService() PushConsumerImpl.createConsumeService}。
 * <p>
 * TODO:
 *  <ol>
 *  <li>首次领取根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动 {@code mq-receive-<clientId前8位>-1} 线程 → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} → {@link ProcessQueueImpl#receiveMessage() ProcessQueueImpl.receiveMessage} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#receive(String, MessageQueue, int, long) ClientManagerImpl.receive}。响应先转换为本 JVM 的 {@link MessageViewImpl MessageViewImpl}，再由 {@link ProcessQueueImpl#onReceiveMessageResult ProcessQueueImpl.onReceiveMessageResult} → {@link ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} 登记缓存和续期信息；线程池尚未执行本批业务。
 *  </li>
 *  <li>业务与结果根入口：同一次 {@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的接收链 → {@link StandardConsumeService#consume StandardConsumeService.consume} 或 {@link FifoConsumeService#consume FifoConsumeService.consume} → {@link ConsumeService#consume(MessageView, Duration) ConsumeService.consume} → 消费工作线程执行 {@link ConsumeTask#call() ConsumeTask.call}。之后由 {@link ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} 或 {@link ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage} 发结果请求，最终 {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache} → {@link PushConsumerImpl#onMessageReleased() PushConsumerImpl.onMessageReleased}；监听器返回并不等于已经释放缓存。
 *  </li>
 *  <li>后台续期根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} 注册 {@code consumerTimer.scheduleWithFixedDelay} → {@code mq-consumer-timer-<clientId前8位>-1} 线程执行 {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} → {@link ReceiptHandleManager#renewExpiringReceiptHandles() ReceiptHandleManager.renewExpiringReceiptHandles}。只按本地估计申请替换凭据，不重新登记一条缓存。
 *  </li>
 *  <li>关闭根入口：{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 先停止并等待接收线程，再等待已缓存消息的完整处理链，最后退出执行器 → {@link ProcessQueueImpl#drop() ProcessQueueImpl.drop} → {@link ReceiptHandleManager#clear() ReceiptHandleManager.clear} → 请求注销。超时/中断分支只请求停止，不能据此认定所有状态已经清空。
 *  </li>
 *  </ol>
 *  下方分别点击缓存、凭据、唤醒与诊断字段的链接，查看各自的修改时机；这些状态不写入 Broker 检查点。
 */
@Slf4j
public class PushConsumerImpl extends ClientImpl implements PushConsumer {
    // ==================== 常量与运行组件 ====================

    /**
     * 默认有界关闭时间。
     */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    /**
     * 本消费者订阅的 Topic 路由；消费者选择 Topic，但通信客户端不绑定 Topic。
     */
    private final TopicRouteData topicRouteData;

    /**
     * 仅属于本消费者的接收唤醒信号，容量为 1，不保存 MQ 正文或消息条数。
     * <p>维护结束、缓存释放和后台致命失败会 offer(TRUE)；接收线程在空轮询后 take()。
     * 正常关闭另用 interrupt 结束接收等待，不依赖持续积累信号。
     * 多次通知合并成一个标记，offer 返回 false 只表示已有标记，不表示丢失业务消息。
     * 被唤醒后重新检查所有队列和缓存余量，不能根据标记数量推导可以领取多少条消息。
     * <p>
     * TODO:
     *  <ol>
     *  <li>定时通知根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} 注册周期任务 → 定时线程 {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} 的 finally → {@code offer(TRUE)}；即使本轮心跳/续期失败，也会执行这次通知。
     *  </li>
     *  <li>容量通知根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的消息处理链 → {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache} → {@link PushConsumerImpl#onMessageReleased() PushConsumerImpl.onMessageReleased} → {@code offer(TRUE)}；通知发生在缓存锁退出之后。
     *  </li>
     *  <li>致命失败通知根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的 {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} 或 {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} → {@link PushConsumerImpl#stopReceiving PushConsumerImpl.stopReceiving} → {@code offer(TRUE)}，让等待者有机会读到停止状态。
     *  </li>
     *  <li>移除标记的唯一消费链：{@link PushConsumerImpl#start() PushConsumerImpl.start} → 接收线程 {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop}，本轮未观察到缓存增加且仍允许接收时执行 {@code take()}。正常 {@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 用 interrupt 唤醒接收线程，不要求先清空本队列。
     *  </li>
     *  </ol>
     *  容量为 1，已有 TRUE 时后续 offer 可以失败；这是合并通知，不是少处理一条消息。唤醒后重新扫描缓存余量和服务端状态，不按通知数量安排领取。
     */
    private final BlockingQueue<Boolean> receiveSignalQueue = new LinkedBlockingQueue<>(1);

    /**
     * 消费者组。
     */
    private final String consumerGroup;

    /**
     * 应用业务入口。
     */
    private final MessageListener messageListener;

    /**
     * 固定线程、容量和续期配置。
     */
    private final ConsumerConfig consumerConfig;

    /**
     * 此客户端在 Broker 的注册身份。
     */
    private final String clientId = UUID.randomUUID().toString();

    /**
     * 每个服务端队列对应一个客户端缓存。
     * <p>
     * TODO:
     *  <ol>
     *  <li>创建消费者时，主构造器按 {@link PushConsumerImpl#topicRouteData PushConsumerImpl.topicRouteData} 中的每个完整队列身份创建一个 {@link ProcessQueueImpl ProcessQueueImpl}，最后以 {@code List.copyOf} 固定成员。
     *  </li>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} 只遍历已有成员；{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} → {@link ProcessQueueImpl#drop() ProcessQueueImpl.drop} 清理的是每个成员里的缓存，不会移除或替换这个 List 的成员。
     *  </li>
     *  </ol>
     *  因此 List 长度不是当前缓存消息数；消息数来自各成员的 {@link ProcessQueueImpl#handle2Message ProcessQueueImpl.handle2Message}。
     */
    private final List<ProcessQueue> processQueueList;

    /**
     * Proxy 续期职责的本地替代。
     */
    private final ReceiptHandleManager receiptHandleManager;

    /**
     * 保存第一次后台失败用于诊断；业务失败不会自动终止接收。
     * <p>
     * TODO:
     *  <ol>
     *  <li>业务诊断根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的消费链 → {@link ConsumeService#consume(MessageView, Duration) ConsumeService.consume} → 工作线程 {@link ConsumeTask#call() ConsumeTask.call} → failureConsumer → {@link PushConsumerImpl#recordFailure PushConsumerImpl.recordFailure}。监听器抛异常或未返回 SUCCESS 都可能记录。
     *  </li>
     *  <li>任务/结果诊断根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的消费链 → {@link StandardConsumeService#consume StandardConsumeService.consume} 或 {@link FifoConsumeService#consumeIteratively FifoConsumeService.consumeIteratively} 的异常回调；以及 {@link ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} 的请求异常回调、各结果 RPC 临时重试分支 → {@link PushConsumerImpl#recordFailure PushConsumerImpl.recordFailure}。这些分支不必停止接收。
     *  </li>
     *  <li>接收与维护诊断根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} 或 {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} 捕获可继续的异常 → {@link PushConsumerImpl#recordFailure PushConsumerImpl.recordFailure}；致命分支先 {@link PushConsumerImpl#stopReceiving PushConsumerImpl.stopReceiving}，内部再调用 {@link PushConsumerImpl#recordFailure PushConsumerImpl.recordFailure}。
     *  </li>
     *  <li>关闭诊断根入口：{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 在本地线程退出后请求注销，若节点暂不可达则 {@link PushConsumerImpl#recordFailure PushConsumerImpl.recordFailure}，并允许本地关闭结束。
     *  </li>
     *  </ol>
     *  {@link PushConsumerImpl#recordFailure PushConsumerImpl.recordFailure} 使用 complete(throwable) 正常完成 Future，Throwable 是结果值，不是 completeExceptionally；第一个完成者保留，之后的 complete 不覆盖，也不因重试成功或 close 清空。{@link PushConsumerImpl#awaitFailure PushConsumerImpl.awaitFailure} 只读取该结果。
     */
    private final CompletableFuture<Throwable> firstFailureFuture = new CompletableFuture<>();

    /**
     * 接收循环或心跳/凭据续期任务发生的致命错误，关闭后报告。
     * <p>
     * TODO:
     *  <ol>
     *  <li>接收线程根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} → {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} 遇到不能继续的异常 → {@link PushConsumerImpl#stopReceiving PushConsumerImpl.stopReceiving} → {@code compareAndSet(null, throwable)}。
     *  </li>
     *  <li>定时线程根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} 注册周期任务 → {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} 遇到不能继续的异常 → {@link PushConsumerImpl#stopReceiving PushConsumerImpl.stopReceiving} → 同一个 compareAndSet。
     *  </li>
     *  <li>{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 在本地资源收尾后读取它，将后台停止原因交给调用方；不会成功关闭后自动清空。
     *  </li>
     *  </ol>
     *  它只保留导致停止接收的首个原因；普通监听器 FAILURE、可继续的 RPC 故障仅写首次诊断，不自动写这里。
     */
    private final AtomicReference<Throwable> stopCauseAtomicReference = new AtomicReference<>();

    /**
     * 用于拒绝在自己线程中关闭并等待自己。
     * <p>
     * TODO:
     *  <ol>
     *  <li>构造时为消费工作池和定时器创建 {@link PushConsumerImpl#createThreadFactory PushConsumerImpl.createThreadFactory}，此时不因创建工厂就向 Set 加入线程。
     *  </li>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 显式调用接收线程工厂的 newThread；周期任务、业务任务首次提交或需要补建工作线程时，执行器调用同类工厂。工厂先 {@code ownedThreadSet.add(thread)}，之后调用方才启动该线程。
     *  </li>
     *  <li>{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 检查当前线程是否属于本 Set，防止业务/接收/定时线程关闭消费者时等待自己。线程结束不 remove；本实例没有清空 Set 的路径。
     *  </li>
     *  </ol>
     *  这是已创建线程的身份集合，不是当前活跃线程集合；不能用 Set.size 判断消费者是否退出。
     */
    private final Set<Thread> ownedThreadSet = ConcurrentHashMap.newKeySet();

    /**
     * 关闭线程等待缓存排空的监视器，与接收信号队列、PushConsumer 生命周期锁是三个不同对象。
     * <p>close 在此对象上循环检查缓存数并 timedWait；释放回调 notifyAll 只提示重新检查。
     * timedWait 释放的是本对象的锁，不是 close 持有的 PushConsumer 生命周期锁。
     * <p>
     * TODO:
     *  <ol>
     *  <li>等待根入口：{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 先等待接收线程退出，再在此监视器内循环检查全部缓存数；非零则 timedWait。
     *  </li>
     *  <li>通知根入口：{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的消费结果链 → {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache} 扣减本地缓存并退出其锁 → {@link PushConsumerImpl#onMessageReleased() PushConsumerImpl.onMessageReleased} → 此监视器上的 notifyAll；随后等待者重新检查缓存数。
     *  </li>
     *  </ol>
     *  notifyAll 不把缓存置零。timedWait 只释放 cacheDrainMonitor 的锁，不释放 close 所持的消费者生命周期锁；强制停止后的再次 close 跳过这段缓存等待。
     */
    private final Object cacheDrainMonitor = new Object();

    /**
     * 接收循环是否允许继续；false 是停止请求，不代表 receiveThread 已经真实退出。
     * <p>
     * TODO:
     *  <ol>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 登记成功后设为 true，再注册周期任务并启动接收线程；登记失败时不走这次赋值。
     *  </li>
     *  <li>{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 设为 false 并中断接收线程；{@link PushConsumerImpl#start() PushConsumerImpl.start} 的线程启动失败分支也设为 false。
     *  </li>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 启动的 {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} 或 {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} → {@link PushConsumerImpl#stopReceiving PushConsumerImpl.stopReceiving} 设为 false。
     *  </li>
     *  </ol>
     *  仅表示不再允许新一轮领取；不能中断已进入的 RPC，也不表示工作池、定时器或接收线程已经退出。
     */
    private volatile boolean receiveLoopEnabled;

    /**
     * 本地资源退出并完成注销处理后为 true；暂时不可达节点可等待远端租期结束。
     * <p>
     * TODO:
     *  <ol>
     *  <li>{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 在从未启动的分支关闭并等待执行器、清理凭据后设为 true。
     *  </li>
     *  <li>{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 在已启动分支等待本地线程退出、drop 缓存并清理凭据，再尝试注销；注销成功或仅有暂时不可达时设为 true，其他注销错误会使它保持 false 以允许再次 close。
     *  </li>
     *  </ol>
     *  {@link PushConsumerImpl#isTerminated() PushConsumerImpl.isTerminated} 只返回这个标志。后台停止原因可能在赋值后仍被 close 抛出，因此 true 不等于整个运行期间从未出错，也不证明每个远端节点已经收到注销。
     */
    private volatile boolean closed;

    /**
     * 显式 start 只能调用一次。
     * <p>
     * TODO:
     *  <ol>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 先请求登记，全部登记成功后才设为 true；登记失败的清理分支不设置它，调用方仍可再次 start。
     *  </li>
     *  <li>一旦设为 true，即使随后启动线程失败，也不会恢复 false；{@link PushConsumerImpl#start() PushConsumerImpl.start} 与 {@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 均在消费者生命周期锁内检查它。
     *  </li>
     *  </ol>
     *  它表示启动流程已经越过登记阶段，不代表当前线程仍在运行，也不是“正在接收”的状态。
     */
    private boolean started;

    /**
     * close 发起后不允许重新 start。
     * <p>
     * TODO:
     *  <ol>
     *  <li>{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 通过自线程关闭检查、确认尚未 closed 后设为 true。
     *  </li>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 已登记但后续安排任务/创建接收线程失败的异常分支也设为 true；之后不恢复 false。
     *  </li>
     *  </ol>
     *  {@link PushConsumerImpl#start() PushConsumerImpl.start} 用它拒绝重新启动；{@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} 用它配合线程中断状态区分关闭退出与异常停止。普通后台错误由 stopReceiving 处理，不直接设置它。
     */
    private volatile boolean closeRequested;

    /**
     * 已触发强制停止；后续 close 只等待真实线程退出，不等待被取消的 Future。
     * <p>
     * TODO:
     *  <ol>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 已登记但启动线程失败时设为 true，停止续期并 shutdownNow 两个执行器。
     *  </li>
     *  <li>{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 的等待阶段超时、被中断或抛 RuntimeException 时设为 true，同样停止续期并请求中断执行器；本次 close 随即抛出，不保证已清理缓存。
     *  </li>
     *  <li>之后再次 {@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 会跳过等待缓存处理链，仍须等待真实线程退出，再 drop 剩余缓存；标志不恢复 false。
     *  </li>
     *  </ol>
     *  shutdownNow 只是取消/中断请求，不能强行终止忽略中断的监听器，也不能把剩余业务当作处理成功。
     */
    private volatile boolean forcedStop;

    /**
     * 驱动 {@link #runReceiveEventLoop()} 的独立线程；不是消费工作池或定时器。
     * <p>
     * TODO:
     *  <ol>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 登记成功后通过 {@link PushConsumerImpl#createThreadFactory PushConsumerImpl.createThreadFactory} 创建线程并赋给本字段，再执行 Thread.start，由它运行 {@link PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop}。
     *  </li>
     *  <li>{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 设置停止标志、interrupt 并 timedJoin 这个线程；退出后仍保留 Thread 引用，不设回 null。
     *  </li>
     *  </ol>
     *  字段非 null 只能证明创建过；关闭代码用 isAlive 判断它是否已经真实结束。
     */
    private Thread receiveThread;

    /**
     * 执行完整消费处理中的业务与结果请求；线程数由 {@link ConsumerConfig#consumeWorkerThreadCount} 决定。
     * <p>
     * TODO:
     *  <ol>
     *  <li>主构造器创建/赋值本字段；构造消费者并不向本消费者工作池提交业务任务。
     *  </li>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 开始安排任务；{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 正常收尾先等待消息链再 shutdown/awaitTermination，启动失败或关闭等待异常则 shutdownNow。字段引用不会清空或替换。
     *  </li>
     *  </ol>
     *  工作池中的每次任务由 {@link PushConsumerImpl#createThreadFactory PushConsumerImpl.createThreadFactory} 登记线程身份；正在执行业务、等待业务结果、结果请求重试是不同阶段，不以监听器返回就释放缓存。
     */
    private ExecutorService consumeWorkerExecutor;

    /**
     * 本消费者共用的单线程定时调度资源，类型为 ScheduledExecutorService，不是 java.util.Timer。
     * <p>周期执行 {@link #runHeartbeatAndReceiptRenewalTask()}，也接受消费服务的延迟重试安排。
     * 心跳/续期 RPC 会直接占用该定时线程；重试到期后仅提交消费工作池，不在此执行业务监听器。
     * <p>
     * TODO:
     *  <ol>
     *  <li>主构造器创建/赋值本字段；构造消费者并不向本消费者工作池提交业务任务。
     *  </li>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 开始安排任务；{@link PushConsumerImpl#close(Duration) PushConsumerImpl.close} 正常收尾先等待消息链再 shutdown/awaitTermination，启动失败或关闭等待异常则 shutdownNow。字段引用不会清空或替换。
     *  </li>
     *  </ol>
     *  {@link PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} 是 scheduleWithFixedDelay 周期任务；{@link ConsumeService#consume(MessageView, Duration) ConsumeService.consume} 和 ProcessQueueImpl 的各个 Later 方法使用 schedule 安排一次动作。后二者不是另一个周期，也不在定时线程执行监听器。
     */
    private ScheduledExecutorService consumerTimer;

    /**
     * 按主题模式选择的调度方式。
     * <p>
     * TODO:
     *  <ol>
     *  <li>主构造器创建/赋值本字段；构造消费者并不向本消费者工作池提交业务任务。
     *  </li>
     *  <li>{@link PushConsumerImpl#start() PushConsumerImpl.start} 注册周期维护与启动接收线程，后续领取成功才开始消费调度。
     *  </li>
     *  </ol>
     *  类型选择只发生在构造时的 {@link PushConsumerImpl#createConsumeService() PushConsumerImpl.createConsumeService}；消费过程中不替换这个引用，FIFO 的后续推进由 Future 完成而不是换一套服务对象决定。
     */
    private ConsumeService consumeService;

    // ==================== 构造与订阅配置 ====================

    /**
     * 显式指定订阅 Topic 与组；不同 Topic 的消费者可共享 ClientManager，但各自管理线程与缓存。
     * <p>
     * TODO:Java 17 要求 this(...) 是构造器的第一条语句，不能先声明局部配置再委托。
     *     此处直接构造 ConsumerConfig 并委托给下一构造器，共用参数校验与初始化。
     *     需要逐项设置配置时，调用方可以先构造 ConsumerConfig，再使用对应重载。
     */
    public PushConsumerImpl(
            ClientManager clientManager,
            String topic,
            String group,
            MessageListener messageListener,
            int consumeWorkerThreadCount,
            int cacheCount)
            throws ClientException {
        this(
                clientManager,
                topic,
                group,
                messageListener,
                ConsumerConfig.builder()
                        .consumeWorkerThreadCount(consumeWorkerThreadCount)
                        .cachedMessageCountPerQueue(cacheCount)
                        .cachedMessageBytesPerQueue(
                                Math.max(
                                        1024 * 1024L,
                                        clientManager
                                                .getTopicRouteData(topic)
                                                .getMaxMessageBytes()))
                        .build());
    }

    /**
     * 从指定 Topic 的路由取得策略并创建缓存；不创建运行中的消费线程，也不新建 Channel。
     */
    public PushConsumerImpl(
            ClientManager clientManager,
            String topic,
            String group,
            MessageListener messageListener,
            ConsumerConfig consumerConfig)
            throws ClientException {
        super(clientManager);
        this.topicRouteData = clientManager.getTopicRouteData(topic);
        this.consumerGroup = Objects.requireNonNull(group, "group");
        this.messageListener = Objects.requireNonNull(messageListener, "listener");
        this.consumerConfig = Objects.requireNonNull(consumerConfig, "config");
        if (!topicRouteData.getConsumerGroups().contains(group)
                || consumerConfig.getConsumeWorkerThreadCount() <= 0
                || consumerConfig.getCachedMessageCountPerQueue() <= 0
                || consumerConfig.getReceiveBatchSize() <= 0
                || consumerConfig.getReceiveBatchSize() > 64
                || consumerConfig.getCachedMessageBytesPerQueue()
                        < topicRouteData.getMaxMessageBytes()) {
            throw new IllegalArgumentException("组、线程数、缓存容量或批次大小不合法");
        }
        if (positiveNanos(consumerConfig.getHeartbeatAndReceiptRenewalInterval())
                >= topicRouteData.getInvisibleDuration().toNanos() / 2) {
            throw new IllegalArgumentException("心跳与凭据续期检查间隔必须小于不可见时间的一半");
        }
        if (positiveNanos(consumerConfig.getMaxRenewDuration())
                < topicRouteData.getInvisibleDuration().toNanos()) {
            throw new IllegalArgumentException("最大续期时间不能短于首次投递的不可见时间");
        }
        receiptHandleManager =
                new ReceiptHandleManager(
                        clientManager, group, consumerConfig.getMaxRenewDuration());
        // 构造执行器对象不会启动线程；与上游一样，队列和消费服务由所属消费者组装。
        consumeWorkerExecutor =
                Executors.newFixedThreadPool(
                        consumerConfig.getConsumeWorkerThreadCount(),
                        createThreadFactory("mq-consume-worker"));
        consumerTimer =
                Executors.newSingleThreadScheduledExecutor(
                        createThreadFactory("mq-consumer-timer"));
        consumeService = createConsumeService();
        List<ProcessQueue> queueCacheList = new ArrayList<>();
        for (MessageQueue messageQueue : topicRouteData.getMessageQueues()) {
            queueCacheList.add(new ProcessQueueImpl(this, messageQueue));
        }
        processQueueList = List.copyOf(queueCacheList);
    }

    // ==================== 消费组件组装与源码持有关系 ====================

    /**
     * 对应上游 createConsumeService：只按主题模式选择实现，不为每个队列创建执行器。
     */
    protected ConsumeService createConsumeService() {
        if (topicRouteData.getMessageType() == MessageType.FIFO) {
            return new FifoConsumeService(
                    clientId,
                    consumerGroup,
                    messageListener,
                    receiptHandleManager,
                    consumeWorkerExecutor,
                    consumerTimer,
                    this::recordFailure,
                    consumerConfig.isFifoConsumeAccelerator());
        }
        return new StandardConsumeService(
                clientId,
                consumerGroup,
                messageListener,
                receiptHandleManager,
                consumeWorkerExecutor,
                consumerTimer,
                this::recordFailure);
    }

    /**
     * ProcessQueueImpl 与上游一样从所属消费者取得消费服务。
     */
    public ConsumeService getConsumeService() {
        return consumeService;
    }

    /**
     * 对应上游 getScheduler；心跳、续期和一次性重试共用本资源。
     */
    public ScheduledExecutorService getScheduler() {
        return consumerTimer;
    }

    /**
     * 当前订阅组。
     */
    public String getConsumerGroup() {
        return consumerGroup;
    }

    /**
     * 本例固定路由中的重试间隔和次数上限，不另建空的重试策略壳。
     */
    public TopicRouteData getTopicRouteData() {
        return topicRouteData;
    }

    /**
     * 本例缓存与续期配置。
     */
    ConsumerConfig getConsumerConfig() {
        return consumerConfig;
    }

    /**
     * 本例的领取凭据续期适配组件，供队列登记与清理使用。
     */
    ReceiptHandleManager getReceiptHandleManager() {
        return receiptHandleManager;
    }

    // ==================== 结果请求：同步模型适配与异步消费结果 ====================

    /**
     * 对应上游消费者的异步 ackMessage；本例在共享工作池中适配同步便捷接口（底层是 FutureStub），返回 RPC 完成信号。
     * TODO:凭据查找与请求共用 receiptHandleManager 锁；退出锁后，队列才完成请求 Future 和释放缓存。
     */
    ListenableFuture<Void> ackMessage(MessageView messageView) {
        return submitResultRequest(
                () -> {
                    synchronized (receiptHandleManager) {
                        ReceiptHandle receiptHandle =
                                receiptHandleManager.getReceiptHandle(
                                        messageView.getReceiptHandle());
                        log.info(
                                "SDK_ACK_REQUEST group={} queue={} offset={} messageId={}",
                                consumerGroup,
                                receiptHandle.getMessageQueue(),
                                receiptHandle.getOffset(),
                                messageView.getMessageId());
                        clientManager.acknowledge(consumerGroup, receiptHandle);
                    }

                    return null;
                });
    }

    /**
     * 对应上游消费失败后调整不可见期：SDK 将重试间隔传给同一个 changeInvisibleDuration RPC。
     * Broker 只重设本次领取期限；期限到达后消费者重新领取原消息，生产者不补发。
     * <p>
     * TODO:普通失败的结果任务取得当前凭据并持有 ReceiptHandleManager 锁完成请求。
     *   这里不把响应的新凭据写回本地登记，因为延期成功后当前消费链马上结束，{@link ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} 的结果回调会 {@link ProcessQueueImpl#evictCache ProcessQueueImpl.evictCache} → {@link ReceiptHandleManager#remove ReceiptHandleManager.remove}；持续执行业务的自动续期才更新 Registration.currentReceiptHandle。
     *   若请求未能正常返回，不能证明 Broker 未调整期限；上层仍按结果异常路径处理，不自动补发一条 MQ 消息。
     */
    ListenableFuture<Void> changeInvisibleDuration(MessageView messageView) {
        return submitResultRequest(
                () -> {
                    synchronized (receiptHandleManager) {
                        ReceiptHandle receiptHandle =
                                receiptHandleManager.getReceiptHandle(
                                        messageView.getReceiptHandle());
                        clientManager.changeInvisibleDuration(
                                consumerGroup,
                                receiptHandle,
                                getTopicRouteData().getRetryDelay().toNanos());
                    }

                    return null;
                });
    }

    /**
     * 对应上游 forwardMessageToDeadLetterQueue 的通信职责。
     * <p>上游 Proxy 后续负责确认；当前 Broker 只保存死信，所以本例显式先保存、再确认。
     * 两个请求重复执行依赖 Broker 原有幂等处理，不重复调用业务监听器。
     */
    ListenableFuture<Void> forwardMessageToDeadLetterQueue(MessageView messageView) {
        return submitResultRequest(
                () -> {
                    synchronized (receiptHandleManager) {
                        ReceiptHandle receiptHandle =
                                receiptHandleManager.getReceiptHandle(
                                        messageView.getReceiptHandle());
                        clientManager.forwardMessageToDeadLetterQueue(
                                consumerGroup,
                                receiptHandle,
                                messageView.getDeliveryAttempt(),
                                ((MessageViewImpl) messageView).getConsumeThrowable());
                        clientManager.acknowledge(consumerGroup, receiptHandle);
                    }

                    return null;
                });
    }

    /**
     * 本例同步 SDK 等待 的执行适配，不属于消费策略。
     * TODO:关闭超时只请求中断，不代表原业务线程已经退出。若它稍后返回，执行器已拒绝新提交，
     *  允许这个仍存活的本消费者线程直接完成最后一次结果请求；不创建新线程、不再接收消息。
     *  外部调用者不能借此绕过关闭。临时请求失败后，已关闭的定时器会使请求异常结束。
     */
    private ListenableFuture<Void> submitResultRequest(Callable<Void> rpcCallable) {
        try {
            return MoreExecutors.listeningDecorator(consumeWorkerExecutor).submit(rpcCallable);
        } catch (RejectedExecutionException rejectedExecutionException) {
            if (!ownedThreadSet.contains(Thread.currentThread())) {
                return Futures.immediateFailedFuture(rejectedExecutionException);
            }
            try {
                return Futures.immediateFuture(rpcCallable.call());
            } catch (Throwable throwable) {
                return Futures.immediateFailedFuture(throwable);
            }
        }
    }

    // ==================== 对外生命周期：启动与关闭 ====================

    /**
     * 注册后启动线程；接收经 {@link ProcessQueue#receiveMessage()} 进入 {@link
     * ConsumeService#consume(ProcessQueue, List)}，最后调用应用监听器。
     * <p>
     * TODO:消息类型决定执行策略，而不是 ProcessQueue 的 Map 决定顺序。
     *  {@link TopicRouteData#messageType} 为 FIFO 时创建 {@link FifoConsumeService}，否则创建
     *  {@link StandardConsumeService}；两者共用消费线程池，但提交任务的时机不同。
     *
     * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.consumer.PushConsumerImpl#createConsumeService() PushConsumerImpl.createConsumeService}。
     */
    public synchronized void start() throws ClientException {
        // 1. 拒绝重复启动，并向 Broker 登记消费者；登记失败时不启动本地工作线程。
        if (started || closeRequested) {
            throw new IllegalStateException("消费者已启动或已请求关闭");
        }
        try {
            clientManager.registerConsumer(topicRouteData.getTopic(), consumerGroup, clientId);
        } catch (ClientException | RuntimeException runtimeException) {
            // 多节点登记可能部分成功；只撤销本实例，不影响已经运行的其他消费者。
            try {
                clientManager.unregisterConsumer(topicRouteData.getTopic(), clientId);
            } catch (ClientException | RuntimeException cleanupRuntimeException) {
                runtimeException.addSuppressed(cleanupRuntimeException);
            }
            throw runtimeException;
        }
        started = true;
        try {
            // 2. 执行器、服务和队列已经组装；登记成功后才安排周期维护与接收任务。
            // 3. 启动周期维护与独立接收线程；业务监听器由消费服务提交给业务线程池。
            receiveLoopEnabled = true;
            consumerTimer.scheduleWithFixedDelay(
                    this::runHeartbeatAndReceiptRenewalTask,
                    consumerConfig.getHeartbeatAndReceiptRenewalInterval().toNanos(),
                    consumerConfig.getHeartbeatAndReceiptRenewalInterval().toNanos(),
                    TimeUnit.NANOSECONDS);
            receiveThread = createThreadFactory("mq-receive").newThread(this::runReceiveEventLoop);
            receiveThread.start();
        } catch (RuntimeException | Error startFailureThrowable) {
            receiveLoopEnabled = false;
            closeRequested = true;
            forcedStop = true;
            receiptHandleManager.stopRenewing();
            if (consumeWorkerExecutor != null) {
                consumeWorkerExecutor.shutdownNow();
            }
            if (consumerTimer != null) {
                consumerTimer.shutdownNow();
            }
            // 启动到一半也必须等待已经创建的线程退出，不能把尚未结束的本地任务当作已退出。
            try {
                close(CLOSE_TIMEOUT);
            } catch (InterruptedException cleanupInterruptedException) {
                Thread.currentThread().interrupt();
                startFailureThrowable.addSuppressed(cleanupInterruptedException);
            } catch (RuntimeException cleanupRuntimeException1) {
                startFailureThrowable.addSuppressed(cleanupRuntimeException1);
            }
            throw startFailureThrowable;
        }
    }

    /**
     * 使用默认上限关闭。
     */
    @Override
    public void close() throws InterruptedException, ClientException {
        close(CLOSE_TIMEOUT);
    }

    /**
     * 先停止接收，保留线程池和定时器等待已领取任务，再按顺序关闭线程资源。
     *
     * <p>普通失败交回 Broker 等待重投后已不在客户端缓存中；关闭不会保证所有 Broker 消息处理完。 超时停止续期并尝试中断，不把中断请求当成真实退出；调用方解除阻塞后可以再次
     * close。
     */
    public void close(Duration timeout) throws InterruptedException, ClientException {
        // 1. 关闭线程不能等待自己；用一个统一截止时间限制整个关闭过程。
        if (ownedThreadSet.contains(Thread.currentThread())) {
            throw new IllegalStateException("不能从消费者自己的线程调用 close");
        }
        long deadline = System.nanoTime() + positiveNanos(timeout);
        synchronized (this) {
            if (closed) {
                return;
            }

            // 2. 停止新领取，并等待接收线程退出，防止关闭时继续增加本地缓存。
            closeRequested = true;
            receiveLoopEnabled = false;
            if (!started) {
                consumeWorkerExecutor.shutdownNow();
                consumerTimer.shutdownNow();
                awaitExecutorTermination(consumeWorkerExecutor, deadline);
                awaitExecutorTermination(consumerTimer, deadline);
                receiptHandleManager.clear();
                closed = true;
                return;
            }
            try {
                long remaining;
                if (receiveThread != null) {
                    receiveThread.interrupt();
                    remaining = deadline - System.nanoTime();
                    if (remaining > 0) {
                        TimeUnit.NANOSECONDS.timedJoin(receiveThread, remaining);
                    }
                    if (receiveThread.isAlive()) {
                        throw new IllegalStateException("接收线程尚未退出");
                    }
                }

                // 3. 让已领取消息完成业务、重试与确认；等待期间保留工作池和维护调度器。
                // TODO:不能先 shutdown 工作池：FIFO 重试和下一条消息仍需要向它提交任务。
                if (!forcedStop) {
                    synchronized (cacheDrainMonitor) {
                        while (getCachedMessageCount() > 0) {
                            remaining = deadline - System.nanoTime();
                            if (remaining <= 0) {
                                throw new IllegalStateException("关闭超时：已领取消息尚未完成");
                            }
                            TimeUnit.NANOSECONDS.timedWait(cacheDrainMonitor, remaining);
                        }
                    }
                }

                // 4. 已领取任务处理结束后，再关闭业务线程池和维护调度器并等待它们退出。
                if (consumeWorkerExecutor != null) {
                    consumeWorkerExecutor.shutdown();
                    awaitExecutorTermination(consumeWorkerExecutor, deadline);
                }
                if (consumerTimer != null) {
                    consumerTimer.shutdown();
                    awaitExecutorTermination(consumerTimer, deadline);
                }
            } catch (InterruptedException | RuntimeException shutdownFailureThrowable) {
                forcedStop = true;
                receiptHandleManager.stopRenewing();
                if (consumerTimer != null) {
                    consumerTimer.shutdownNow();
                }
                if (consumeWorkerExecutor != null) {
                    consumeWorkerExecutor.shutdownNow();
                }
                throw shutdownFailureThrowable;
            }

            // 5. 所有本地线程退出后清理缓存与凭据，再请求 Broker 注销本消费者。
            processQueueList.forEach(ProcessQueue::drop);
            receiptHandleManager.clear();
            ClientException unregisterClientException = null;
            try {
                clientManager.unregisterConsumer(topicRouteData.getTopic(), clientId);
            } catch (ClientException runtimeException) {
                if (runtimeException instanceof ProxyTimeoutException) {
                    // 本地线程已退出；不可达节点的登记等租期结束，不声称远端已注销。
                    recordFailure(runtimeException);
                } else {
                    unregisterClientException = runtimeException;
                }
            }
            closed = unregisterClientException == null;

            // 6. 后台已有停止原因时先报告它，注销错误不能盖过它；注销失败仍允许调用方再试 close。
            Throwable throwable = stopCauseAtomicReference.get();
            if (throwable != null) {
                IllegalStateException illegalStateException =
                        new IllegalStateException("消费者本地线程已退出，但接收或维护发生异常", throwable);
                if (unregisterClientException != null && unregisterClientException != throwable) {
                    illegalStateException.addSuppressed(unregisterClientException);
                }
                throw illegalStateException;
            }
            if (unregisterClientException != null) {
                throw unregisterClientException;
            }
        }
    }

    // ==================== 对外观测：缓存、诊断与退出状态 ====================

    /**
     * 全部队列当前缓存条数，含等待重试的消息。
     */
    public int getCachedMessageCount() {
        return Math.toIntExact(
                processQueueList.stream().mapToLong(ProcessQueue::getCachedMessageCount).sum());
    }

    /**
     * 全部队列正文缓存字节数，不含 Java 对象头等开销。
     */
    public long getCachedMessageBytes() {
        return processQueueList.stream().mapToLong(ProcessQueue::getCachedMessageBytes).sum();
    }

    /**
     * 有界等待第一次后台失败，即使之后重试成功也保留该诊断。
     */
    public Throwable awaitFailure(Duration timeout) throws InterruptedException, TimeoutException {
        try {
            return firstFailureFuture.get(positiveNanos(timeout), TimeUnit.NANOSECONDS);
        } catch (ExecutionException executionException) {
            throw new IllegalStateException(executionException);
        }
    }

    /**
     * 本地线程已退出，且注销已完成或只剩不可达节点等待租期清理时为 true。
     */
    public boolean isTerminated() {
        return closed;
    }

    // ==================== 接收事件循环与心跳/凭据续期任务 ====================

    /**
     * 由 receiveThread 长期运行的接收循环；没有进展时等待 receiveSignalQueue，每次唤醒重新扫描真实状态。
     * <p>这是普通 Java 线程驱动的本地事件循环，不是 Netty 的 EventLoop 对象；应用业务交给消费工作池。
     */
    private void runReceiveEventLoop() {
        try {
            while (receiveLoopEnabled) {
                // 1. 接收线程逐个检查队列，请 ProcessQueue 按本地缓存余量向 Broker 领取。
                boolean received = false;
                for (ProcessQueue processQueue : processQueueList) {
                    if (!receiveLoopEnabled) {
                        break;
                    }
                    long cachedCount = processQueue.getCachedMessageCount();
                    try {
                        processQueue.receiveMessage();
                    } catch (BadRequestException badRequestException) {
                        if (badRequestException.getResponseCode()
                                != Code.INVALID_RECEIPT_HANDLE_VALUE) {
                            throw badRequestException;
                        }
                        recordFailure(badRequestException);
                        continue;
                    } catch (ProxyTimeoutException throwable) {
                        // 节点不可达或整批登记失效，不妨碍本接收线程继续检查其他队列。
                        recordFailure(throwable);
                        continue;
                    }
                    // 接收结果由 ProcessQueueImpl 交给服务；完成过快时由释放通知唤醒下一轮。
                    received |= processQueue.getCachedMessageCount() > cachedCount;
                }

                // 3. 本轮没有取得消息时阻塞等待通知，避免持续空转请求 Broker。
                if (receiveLoopEnabled && !received) {
                    receiveSignalQueue.take();
                }
            }
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            if (receiveLoopEnabled) {
                stopReceiving(interruptedException);
            }
        } catch (Throwable throwable) {
            // close 中断接收线程时，等待信号和等待 RPC 都是正常退出；远端取消不是本地中断。
            if (!closeRequested || !Thread.currentThread().isInterrupted()) {
                stopReceiving(throwable);
            }
        }
    }

    /**
     * 执行一轮消费者心跳与领取凭据续期检查，最后唤醒接收循环。
     * <p>由 {@link #consumerTimer} 按 {@link ConsumerConfig#heartbeatAndReceiptRenewalInterval} 周期调用；本方法不是长期 while 循环。
     * 心跳和续期当前使用阻塞 RPC，可能推迟同一定时器上的其他到期任务，不承诺精确毫秒执行。
     */
    private void runHeartbeatAndReceiptRenewalTask() {
        try {
            // 1. SDK 定期向 Broker 更新消费者登记，避免活跃消费者的登记过期。
            try {
                clientManager.registerConsumer(topicRouteData.getTopic(), consumerGroup, clientId);
            } catch (ProxyTimeoutException transientRpcException) {
                recordFailure(transientRpcException);
            }

            // 2. 按配置检查已领取消息的期限，需要时向 Broker 请求续期。
            if (consumerConfig.isAutoRenew()) {
                receiptHandleManager.renewExpiringReceiptHandles();
            }
        } catch (ProxyTimeoutException transientRpcException1) {
            // 续期已检查其他领取记录；现在只记录本轮第一个临时 RPC 故障。
            recordFailure(transientRpcException1);
        } catch (Throwable throwable) {
            if (!forcedStop || !Thread.currentThread().isInterrupted()) {
                stopReceiving(throwable);
            }
        } finally {
            // 3. 唤醒接收循环，让它重新检查延迟到期或恢复可见的消息。
            receiveSignalQueue.offer(Boolean.TRUE);
        }
    }

    // ==================== 本地通知与失败记录 ====================

    /**
     * 一条消息释放后的两个本地通知：允许接收线程重新检查容量，允许关闭线程重新检查是否排空。
     * <p>
     * TODO:
     *  offer(TRUE) 不发送 MQ 消息，也不调用 Broker；notifyAll 不表示已经排空。
     *  ProcessQueue 先释放缓存锁再回调本方法，结果请求也已退出凭据管理器锁，避免锁顺序反转。
     */
    protected void onMessageReleased() {
        receiveSignalQueue.offer(Boolean.TRUE);
        synchronized (cacheDrainMonitor) {
            cacheDrainMonitor.notifyAll();
        }
    }

    /**
     * 只记录第一次诊断；监听器失败与临时 RPC 故障不必停止接收。
     */
    void recordFailure(Throwable throwable) {
        firstFailureFuture.complete(throwable);
    }

    /**
     * 接收设施失败时停止新领取，已领取任务保留结果处理机会。
     */
    private void stopReceiving(Throwable throwable) {
        stopCauseAtomicReference.compareAndSet(null, throwable);
        receiveLoopEnabled = false;
        recordFailure(throwable);
        receiveSignalQueue.offer(Boolean.TRUE);
    }

    // ==================== 内部线程资源与时间边界 ====================

    /**
     * 线程名字标明职责，同时记录用于防止线程等待自己。
     */
    private ThreadFactory createThreadFactory(String prefix) {
        AtomicInteger sequenceAtomicInteger = new AtomicInteger();
        return workerRunnable -> {
            Thread thread =
                    new Thread(
                            workerRunnable,
                            prefix
                                    + "-"
                                    + clientId.substring(0, 8)
                                    + "-"
                                    + sequenceAtomicInteger.incrementAndGet());
            ownedThreadSet.add(thread);
            return thread;
        };
    }

    /**
     * 等待真实线程退出；不能用 isShutdown 代替。
     */
    private void awaitExecutorTermination(ExecutorService executorService, long deadline)
            throws InterruptedException {
        if (!executorService.awaitTermination(
                Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
            throw new IllegalStateException("关闭超时：线程仍在运行");
        }
    }

    /**
     * 拒绝无限等待和溢出的时间配置。
     */
    private static long positiveNanos(Duration timeout) {
        long nanos = Objects.requireNonNull(timeout, "timeout").toNanos();
        if (nanos <= 0 || nanos > Long.MAX_VALUE / 4) {
            throw new IllegalArgumentException("等待时间必须为合理正数");
        }
        return nanos;
    }
}
