package com.xhj.canal.instance.core;

/**
 * CanalInstanceGenerator
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.instance.core.CanalInstanceGenerator}，隔离Server与具体源组装。
 */
@FunctionalInterface
public interface CanalInstanceGenerator {
    /**
     * 根据实例名提供实际组件关系，不启动实例。
     * Server.start(destination) 在该名称尚未注册时调用本方法，再注册并启动返回实例。
     * 多个名称需要各自对应的实例和有状态组件；当前单实例实验只返回现场已组装的那一份对象。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.instance.core.CanalInstanceGenerator#generate(java.lang.String)}。
     *
     * @param destination Server 本次请求的采集实例逻辑名，不是表名或发送 Topic
     * @return getDestination() 与入参一致的实例，由 Server 负责后续启动和管理
     */
    CanalInstance generate(String destination);
}
