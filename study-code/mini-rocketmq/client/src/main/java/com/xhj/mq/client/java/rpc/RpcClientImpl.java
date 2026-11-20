package com.xhj.mq.client.java.rpc;

import com.google.common.util.concurrent.ListenableFuture;
import com.xhj.mq.protocol.AckMessageRequest;
import com.xhj.mq.protocol.AckMessageResponse;
import com.xhj.mq.protocol.ChangeInvisibleDurationRequest;
import com.xhj.mq.protocol.ChangeInvisibleDurationResponse;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueRequest;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueResponse;
import com.xhj.mq.protocol.GetConfigRequest;
import com.xhj.mq.protocol.GetConfigResponse;
import com.xhj.mq.protocol.HeartbeatRequest;
import com.xhj.mq.protocol.HeartbeatResponse;
import com.xhj.mq.protocol.MessagingServiceGrpc;
import com.xhj.mq.protocol.MessagingServiceGrpc.MessagingServiceFutureStub;
import com.xhj.mq.protocol.NotifyClientTerminationRequest;
import com.xhj.mq.protocol.NotifyClientTerminationResponse;
import com.xhj.mq.protocol.ReceiveMessageRequest;
import com.xhj.mq.protocol.ReceiveMessageResponse;
import com.xhj.mq.protocol.SendMessageRequest;
import com.xhj.mq.protocol.SendMessageResponse;

import io.grpc.ManagedChannel;
import io.grpc.netty.NettyChannelBuilder;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.concurrent.DefaultThreadFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * RpcClientImpl
 * <p>
 * 源码对照：{@link org.apache.rocketmq.client.java.rpc.RpcClientImpl}；上层等待见 {@link com.xhj.mq.client.java.impl.ClientImpl#handleClientFuture}。
 *
 * @author XJks
 * @description 对应官方 RpcClientImpl：拥有 Channel 与生成 FutureStub，直接发起协议请求。
 * <p>不构造领域请求、不转换投递状态异常。每次派生 deadline，禁止自动重发 Send；调用方决定是否重试。
 * <p>
 * TODO:
 *  <ol>
 *  <li>创建资源根入口：应用构造 RpcClientImpl → 创建 ioEventLoopGroup、rpcTaskExecutor、ManagedChannel 与生成 FutureStub，再交给 {@link com.xhj.mq.client.java.impl.ClientManagerImpl ClientManagerImpl} 管理；这里只装配本地通信资源，没有 MQ 请求体。
 *  </li>
 *  <li>请求入口以发送为例：{@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send ProducerImpl.send} → {@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send0 ProducerImpl.send0} → {@link RpcClientImpl#sendMessage RpcClientImpl.sendMessage} → 派生 deadline 的 FutureStub。领取/确认同样返回各自的 ListenableFuture；Future 的网络完成由 gRPC 驱动，不在本类维护一份自建消息关联 Map。
 *  </li>
 *  <li>关闭根入口：应用关闭 {@link com.xhj.mq.client.java.impl.ClientManagerImpl#close() ClientManagerImpl.close} → 本类 {@link RpcClientImpl#close() RpcClientImpl.close}，先停止 Channel，再收尾回调执行器与网络循环。{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#close(Duration) PushConsumerImpl.close} 本身不进入这条共享资源关闭链。
 *  </li>
 *  </ol>
 *  本类字段引用不因一次 RPC 完成而替换；变化的是 Channel/执行器的内部状态与各次请求的 Future。不要把它们与 SDK 接收缓存或 Broker 的消费进度混为一份数据。
 */
public final class RpcClientImpl implements RpcClient, AutoCloseable {
    /**
     * 单次 RPC 等待上限，不是监听器业务超时。
     */
    private final long timeoutNanos;

    /**
     * 本客户端实例独有的 Netty 网络线程；线程不是 Topic、队列或 TCP 连接的身份。
     */
    private final NioEventLoopGroup ioEventLoopGroup;

    /**
     * 本客户端实例的 gRPC 回调和内部 offload 任务，不运行用户监听器。
     */
    private final ExecutorService rpcTaskExecutor;

    /**
     * 本实例独占的 gRPC 通道，供 Stub 发起 RPC；负责底层连接的建立与重连，不代表一个固定的 TCP Socket。
     */
    private final ManagedChannel channel;

    /**
     * 由 proto 生成的异步 Future 调用入口，持有本实例的 {@link #channel} 与基础调用选项。
     * 每次调用协议方法时从它派生带本次 deadline 的 Stub，不修改此字段，也不新建 Channel。
     * Stub 是客户端对象，不是远端 Broker，更不是一个 Socket。
     */
    private final MessagingServiceFutureStub stub;

    /**
     * 远端地址标识，用于 ClientManager 的 endpoint2RpcClient；不保存 Topic 或消费者组。
     */
    private final String endpoint;

    /**
     * 创建一个远端地址的通信资源，不查询或绑定任何 Topic。
     */
    public RpcClientImpl(String host, int port, Duration timeout) {
        Objects.requireNonNull(host, "host");
        timeoutNanos = Objects.requireNonNull(timeout, "timeout").toNanos();
        if (host.isBlank()
                || port <= 0
                || port > 65535
                || timeoutNanos <= 0
                || timeoutNanos > Long.MAX_VALUE / 4) {
            throw new IllegalArgumentException("主机、端口或 RPC 超时不合法");
        }
        endpoint = host.contains(":") ? "[" + host + "]:" + port : host + ":" + port;
        ioEventLoopGroup = new NioEventLoopGroup(1, new DefaultThreadFactory("mq-client-io"));
        rpcTaskExecutor =
                Executors.newFixedThreadPool(2, new DefaultThreadFactory("mq-client-rpc-task"));
        // TODO:自动重发一次 Send 可能追加两条消息；与 RocketMQ SDK 一样关闭 gRPC 自动重试。
        channel =
                NettyChannelBuilder.forAddress(host, port)
                        .usePlaintext()
                        .disableRetry()
                        .eventLoopGroup(ioEventLoopGroup)
                        .channelType(NioSocketChannel.class)
                        .executor(rpcTaskExecutor)
                        .offloadExecutor(rpcTaskExecutor)
                        .maxInboundMessageSize(64 * 1024 * 1024)
                        .build();
        // 只创建客户端调用入口；这里没有请求对象，因此尚未调用任何 MQ RPC。
        // 点击生成的 newFutureStub，可看到它把同一个 Channel 交给 MessagingServiceFutureStub。
        stub = MessagingServiceGrpc.newFutureStub(channel);
    }

    /**
     * 返回本实例访问的远端地址；不代表本端临时端口或一个固定 TCP 四元组。
     */
    @Override
    public String getEndpoint() {
        return endpoint;
    }

    /**
     * 对应生成的 getConfig 方法；Future 的类型就是该 RPC 的响应。
     */
    @Override
    public ListenableFuture<GetConfigResponse> getConfig(GetConfigRequest request) {
        return stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS).getConfig(request);
    }

    /**
     * 对应生成的 sendMessage 方法；Future 的类型就是该 RPC 的响应。
     */
    @Override
    public ListenableFuture<SendMessageResponse> sendMessage(SendMessageRequest request) {
        return stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS).sendMessage(request);
    }

    /**
     * 对应生成的 receiveMessage 方法；Future 的类型就是该 RPC 的响应。
     */
    @Override
    public ListenableFuture<ReceiveMessageResponse> receiveMessage(ReceiveMessageRequest request) {
        return stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS).receiveMessage(request);
    }

    /**
     * 对应生成的 ackMessage 方法；Future 的类型就是该 RPC 的响应。
     */
    @Override
    public ListenableFuture<AckMessageResponse> ackMessage(AckMessageRequest request) {
        return stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS).ackMessage(request);
    }

    /**
     * 对应生成的 changeInvisibleDuration 方法；Future 的类型就是该 RPC 的响应。
     */
    @Override
    public ListenableFuture<ChangeInvisibleDurationResponse> changeInvisibleDuration(
            ChangeInvisibleDurationRequest request) {
        return stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS)
                .changeInvisibleDuration(request);
    }

    /**
     * 对应生成的 forwardMessageToDeadLetterQueue 方法；Future 的类型就是该 RPC 的响应。
     */
    @Override
    public ListenableFuture<ForwardMessageToDeadLetterQueueResponse>
            forwardMessageToDeadLetterQueue(ForwardMessageToDeadLetterQueueRequest request) {
        return stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS)
                .forwardMessageToDeadLetterQueue(request);
    }

    /**
     * 对应生成的 heartbeat 方法；Future 的类型就是该 RPC 的响应。
     */
    @Override
    public ListenableFuture<HeartbeatResponse> heartbeat(HeartbeatRequest request) {
        return stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS).heartbeat(request);
    }

    /**
     * 对应生成的 notifyClientTermination 方法；Future 的类型就是该 RPC 的响应。
     */
    @Override
    public ListenableFuture<NotifyClientTerminationResponse> notifyClientTermination(
            NotifyClientTerminationRequest request) {
        return stub.withDeadlineAfter(timeoutNanos, TimeUnit.NANOSECONDS)
                .notifyClientTermination(request);
    }

    /**
     * 关闭此连接及其自建线程；必须先停止使用此连接的消费者。
     */
    @Override
    public void close() {
        List<RuntimeException> failureList = new ArrayList<>();
        boolean interrupted = false;
        try {
            // 1. 停止网络调用。即使等待失败，也要释放本对象拥有的线程。
            try {
                channel.shutdownNow();
                channel.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException interruptedException) {
                interrupted = true;
            } catch (RuntimeException runtimeException) {
                failureList.add(runtimeException);
            }

            // 2. 停止任务线程和网络事件循环。一个资源清理失败不跳过另一个资源。
            try {
                rpcTaskExecutor.shutdownNow();
            } catch (RuntimeException runtimeException1) {
                failureList.add(runtimeException1);
            }
            try {
                ioEventLoopGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
            } catch (RuntimeException runtimeException2) {
                failureList.add(runtimeException2);
            }
            try {
                rpcTaskExecutor.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException interruptedException1) {
                interrupted = true;
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        // 3. 等待返回超时或被中断都不代表资源已退出；最后检查退出状态，保留首个清理异常。
        if (!channel.isTerminated()) {
            failureList.add(new IllegalStateException("gRPC 客户端尚未退出"));
        }
        if (!rpcTaskExecutor.isTerminated()) {
            failureList.add(new IllegalStateException("客户端 RPC 任务线程尚未退出"));
        }
        if (!failureList.isEmpty()) {
            RuntimeException runtimeException3 = failureList.get(0);
            for (int index = 1; index < failureList.size(); index++) {
                RuntimeException runtimeException4 = failureList.get(index);
                if (runtimeException4 != runtimeException3) {
                    runtimeException3.addSuppressed(runtimeException4);
                }
            }
            throw runtimeException3;
        }
    }
}
