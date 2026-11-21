package com.xhj.canal.deployer;

import com.xhj.canal.server.embedded.CanalServerWithEmbedded;

import java.util.List;
import java.util.Objects;

/**
 * CanalController
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.deployer.CanalController} 的嵌入式服务/实例生命周期；省略配置扫描、主备和管理端口。
 * TODO:example 组装具体实例后创建本控制器；start → Server.start(destination) → Instance.start → Parser 线程。
 *   本类不构造 H2、不执行 SQL；MQStarter 由上层在实例启动后单独启动，保留上游采集与发送的分工。
 */
public final class CanalController implements AutoCloseable {
    /**
     * 对外的嵌入式批次服务。
     */
    private final CanalServerWithEmbedded embeddedCanalServer;

    /**
     * 本次运行要启动的实例逻辑名列表，不是数据库表、MQ Topic 或网络地址列表。
     * {@link #start()} 遍历名称调用 {@link CanalServerWithEmbedded#start(String)}，
     * 同一个 Server 按各名称创建/查找各自的 CanalInstance；本列表不是动态配置中心。
     */
    private final List<String> destinationList;

    /**
     * 绑定实际服务与实例列表。
     */
    public CanalController(CanalServerWithEmbedded server, List<String> destinationList) {
        embeddedCanalServer = Objects.requireNonNull(server);
        this.destinationList = List.copyOf(destinationList);
        if (this.destinationList.isEmpty()) throw new IllegalArgumentException("至少配置一个实例");
    }

    /**
     * 启动所有配置实例，失败则收回已启动实例。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.deployer.CanalController#start()}。
     */
    public void start() {
        try {
            embeddedCanalServer.start();
            for (String destination : destinationList) embeddedCanalServer.start(destination);
        } catch (RuntimeException exception) {
            try {
                stop();
            } catch (RuntimeException cleanup) {
                exception.addSuppressed(cleanup);
            }
            throw exception;
        }
    }

    /**
     * 实例先关闭 Parser，再关闭其余组件。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.deployer.CanalController#stop()}。
     */
    public void stop() {
        embeddedCanalServer.stop();
    }

    /**
     * 由组装方按资源所有权结束本次采集运行。
     *
     * <p>资源适配：{@link com.alibaba.otter.canal.deployer.CanalController#stop()}。本例AutoCloseable桥接到stop，上游无同名close。
     */
    @Override
    public void close() {
        stop();
    }
}
