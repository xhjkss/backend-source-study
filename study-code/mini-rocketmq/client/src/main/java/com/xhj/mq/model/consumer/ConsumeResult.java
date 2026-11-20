package com.xhj.mq.model.consumer;

/**
 * ConsumeResult
 *
 * @author XJks
 * @description 监听器的业务执行结果；MQ 是否确认还要看后续确认操作。
 * <p>名称与成功/失败含义沿用 RocketMQ SDK 的 ConsumeResult。
 */
public enum ConsumeResult {
    /**
     * 业务执行成功，可以请求 Broker 确认本次投递。
     */
    SUCCESS,
    /**
     * 业务失败，不能确认；普通和定时消息交回服务端重投，FIFO 在当前消费链中重试。
     */
    FAILURE
}
