package com.xhj.mq.support;

import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.ClientManagerImpl;
import com.xhj.mq.client.java.rpc.RpcClientImpl;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * BrokerGrpcUtils
 *
 * @author XJks
 * @description 测试侧的 Broker gRPC 客户端创建工具，不启动服务端，不缓存客户端或接管测试生命周期。
 * <p>成功时返回完整的 {@link ClientManager}，由调用方通过 try-with-resources 关闭；
 * 创建失败时关闭已经创建成功的客户端，并把清理异常附到原异常中。
 * 服务端由测试显式创建 {@link com.xhj.mq.proxy.grpc.GrpcServer}，先停止消费者，再关闭客户端和服务端。
 */
public final class BrokerGrpcUtils {
    /**
     * 静态工具类不需要实例。
     */
    private BrokerGrpcUtils() {
    }

    /**
     * 为指定地址创建独立客户端，SDK 使用真实单调时钟。
     *
     * @param rpcTimeout 每个客户端的单次 RPC 等待上限，不是监听器处理超时
     * @param addresses  一个或多个远端地址，不绑定 Topic；相同地址不能重复登记
     * @return 由调用方关闭的客户端管理器，创建成功不代表远端已经可用
     */
    public static ClientManager createClientManager(
            Duration rpcTimeout, InetSocketAddress... addresses) {
        return createClientManager(rpcTimeout, System::nanoTime, addresses);
    }

    /**
     * 使用指定 SDK 单调时钟创建客户端；Broker 的时钟仍由测试单独设置。
     *
     * @param rpcTimeout       每个客户端的单次 RPC 等待上限
     * @param nanoTimeSupplier SDK 本地单调时钟，不作为绝对时间发送给 Broker
     * @param addresses        一个或多个远端地址，不绑定 Topic
     * @return 完整且独立的管理器；失败时不向调用方留下部分创建的客户端
     */
    public static ClientManager createClientManager(
            Duration rpcTimeout, LongSupplier nanoTimeSupplier, InetSocketAddress... addresses) {
        // 1. 固定地址输入，避免创建过程中调用方改变数组；空地址列表无法创建管理器。
        Objects.requireNonNull(rpcTimeout, "rpcTimeout");
        Objects.requireNonNull(nanoTimeSupplier, "clock");
        List<InetSocketAddress> endpointList = List.of(addresses);
        if (endpointList.isEmpty()) {
            throw new IllegalArgumentException("至少提供一个 Broker 地址");
        }

        // 2. 每次调用创建全新的客户端，不在工具中按 Broker、地址或 Topic 缓存对象。
        List<RpcClientImpl> rpcClientList = new ArrayList<>();
        try {
            for (InetSocketAddress address : endpointList) {
                rpcClientList.add(
                        new RpcClientImpl(address.getHostString(), address.getPort(), rpcTimeout));
            }
            return new ClientManagerImpl(rpcClientList, nanoTimeSupplier);
        } catch (RuntimeException | Error failureThrowable) {
            // TODO:创建管理器也可能失败；清理一个客户端失败不能阻止其余清理或覆盖最初的异常。
            for (int index = rpcClientList.size() - 1; index >= 0; index--) {
                try {
                    rpcClientList.get(index).close();
                } catch (RuntimeException | Error cleanupFailureThrowable) {
                    failureThrowable.addSuppressed(cleanupFailureThrowable);
                }
            }
            throw failureThrowable;
        }
    }
}
