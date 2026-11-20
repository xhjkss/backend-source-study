package com.xhj.mq.proxy.grpc;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;

import io.grpc.Server;
import io.grpc.netty.NettyServerBuilder;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.DefaultThreadFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * GrpcServer
 *
 * @author XJks
 * @description 监听与生命周期职责对照 {@link org.apache.rocketmq.proxy.grpc.GrpcServer}；Netty 服务组装职责参考 {@link org.apache.rocketmq.proxy.grpc.GrpcServerBuilder}。
 * <p>本例将精简组装放入构造器，独占服务端 IO 与请求线程；只监听本机明文端口，不提供鉴权或 TLS。
 * 调用方拥有 Broker，关闭网络不关闭 Broker，也不删除已提交磁盘消息。
 */
public final class GrpcServer implements AutoCloseable {
    /**
     * 只接收连接，不执行 Broker 请求。
     */
    private final NioEventLoopGroup acceptEventLoopGroup;

    /**
     * 处理服务端 socket 的读写。
     */
    private final NioEventLoopGroup ioEventLoopGroup;

    /**
     * 执行生成 Stub 分派到的手写服务方法。
     */
    private final ExecutorService requestExecutor;

    /**
     * gRPC 服务实例；必须显式启动。
     */
    private final Server server;

    /**
     * 创建资源；port 为 0 时由系统分配空闲端口，避免测试抢占固定端口。
     * 组装职责参考 {@link org.apache.rocketmq.proxy.grpc.GrpcServerBuilder#build()}；服务入口由 {@link com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication#create} 创建。
     */
    public GrpcServer(BrokerController brokerController, int port) {
        // 1. 检查 Broker 和监听端口；构造阶段尚未监听网络连接。
        Objects.requireNonNull(brokerController, "broker");
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("端口须为 0..65535");
        }

        // 2. 服务端分别创建接入、网络 IO 和业务请求线程，不复用客户端线程。
        acceptEventLoopGroup =
                new NioEventLoopGroup(1, new DefaultThreadFactory("mq-server-accept"));
        ioEventLoopGroup = new NioEventLoopGroup(2, new DefaultThreadFactory("mq-server-io"));
        requestExecutor =
                Executors.newFixedThreadPool(4, new DefaultThreadFactory("mq-server-request"));

        // 3. 将 gRPC 入口绑定到请求线程池；请求字节的解析由框架负责。
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", port);
        GrpcMessagingApplication grpcMessagingApplication =
                GrpcMessagingApplication.create(brokerController);
        server =
                NettyServerBuilder.forAddress(address)
                        .bossEventLoopGroup(acceptEventLoopGroup)
                        .workerEventLoopGroup(ioEventLoopGroup)
                        .channelType(NioServerSocketChannel.class)
                        .executor(requestExecutor)
                        .maxInboundMessageSize(64 * 1024 * 1024)
                        .addService(grpcMessagingApplication)
                        .build();
    }

    /**
     * 启动监听；失败时释放本次创建的线程，不让绑定失败泄漏资源。
     * 生命周期对照 {@link org.apache.rocketmq.proxy.grpc.GrpcServer#start()}；本例返回 this 供示例组装。
     */
    public GrpcServer start() throws IOException {
        try {
            server.start();
            return this;
        } catch (IOException | RuntimeException | Error failureThrowable) {
            try {
                close();
            } catch (RuntimeException | Error cleanupFailureThrowable) {
                failureThrowable.addSuppressed(cleanupFailureThrowable);
            }
            throw failureThrowable;
        }
    }

    /**
     * 返回实际监听端口，供独立客户端连接。
     */
    public int getPort() {
        return server.getPort();
    }

    /**
     * 停止网络，再终止本例自建线程；不关闭调用方拥有的 Broker。
     * 生命周期对照 {@link org.apache.rocketmq.proxy.grpc.GrpcServer#shutdown()}；本例以 AutoCloseable.close 暴露关闭，不复制 TLS 证书管理。
     */
    @Override
    public void close() {
        List<RuntimeException> failureList = new ArrayList<>();
        boolean interrupted = false;
        try {
            // 1. 停止网络调用。即使等待失败，也要释放本对象拥有的线程。
            try {
                server.shutdownNow();
                server.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException interruptedException) {
                interrupted = true;
            } catch (RuntimeException runtimeException) {
                failureList.add(runtimeException);
            }

            // 2. 停止任务线程和网络事件循环。一个资源清理失败不跳过另一个资源。
            try {
                requestExecutor.shutdownNow();
            } catch (RuntimeException runtimeException1) {
                failureList.add(runtimeException1);
            }
            for (NioEventLoopGroup eventLoopGroup :
                    List.of(ioEventLoopGroup, acceptEventLoopGroup)) {
                try {
                    eventLoopGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
                } catch (RuntimeException runtimeException2) {
                    failureList.add(runtimeException2);
                }
            }
            try {
                requestExecutor.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException interruptedException1) {
                interrupted = true;
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        // 3. 等待返回超时或被中断都不代表资源已退出；最后检查退出状态，保留首个清理异常。
        if (!server.isTerminated()) {
            failureList.add(new IllegalStateException("gRPC 服务尚未退出"));
        }
        if (!requestExecutor.isTerminated()) {
            failureList.add(new IllegalStateException("服务端请求线程尚未退出"));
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
