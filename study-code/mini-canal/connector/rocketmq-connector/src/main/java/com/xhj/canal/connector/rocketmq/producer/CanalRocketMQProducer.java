package com.xhj.canal.connector.rocketmq.producer;

import com.alibaba.otter.canal.protocol.Message;
import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.canal.client.adapter.support.DmlCodec;
import com.xhj.canal.connector.core.spi.CanalMQProducer;
import com.xhj.canal.connector.core.util.Callback;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.model.message.SendReceipt;

import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * CanalRocketMQProducer
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.connector.rocketmq.producer.CanalRocketMQProducer}，目标改为本仓 mini-rocketmq SDK。
 * <p>每行 Dml 发一条消息，按 schema/表/主键构造通用 FIFO 消息组，不引入目标业务专属锁。
 * MessageUtil先把Entry解释为Dml；部分发送成功后失败会重发整批，可能重复，源确认不代表目标处理成功。
 * <p>
 * TODO:本类属于采集侧 MQ 发送适配，不是向业务方提供的远程 Canal SDK。
 *   根入口：组装方调用 CanalMQStarter.start → 发布线程 run → {@link #send(Message, Callback)}。
 *   每次调用为各 Dml 新建 MQ Message 并取得 SendReceipt，全部成功后调用 {@link Callback#commit()}；
 *   发送或源确认异常时调用 {@link Callback#rollback()} 并向 Starter 传播异常。
 *   producer/topic 是构造时固定的依赖，没有在本类保存批次游标或目标消费进度。
 */
@Slf4j
public final class CanalRocketMQProducer implements CanalMQProducer {
    /**
     * 已连接 mini-rocketmq 的生产者；本类不拥有或关闭连接。
     */
    private final Producer producer;

    /**
     * 目标 FIFO Topic，必须由 Broker 预先定义。
     */
    private final String topic;

    /**
     * 绑定发送 SDK 与目标主题，不引入官方 RocketMQ 运行时。
     */
    public CanalRocketMQProducer(Producer producer, String topic) {
        this.producer = Objects.requireNonNull(producer, "producer");
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic 不能为空");
        }
        this.topic = topic;
    }

    /**
     * 全部 MQ 保存回执返回后才确认源；源确认自身失败也进入 rollback，允许重新处理。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.connector.rocketmq.producer.CanalRocketMQProducer#send(com.alibaba.otter.canal.connector.core.producer.MQDestination, com.alibaba.otter.canal.protocol.Message, com.alibaba.otter.canal.connector.core.util.Callback)}。本例使用mini-rocketmq SDK，发送前将Entry转换为逐行Dml，不复制动态目标与分区配置。
     */
    @Override
    public void send(Message message, Callback callback) {
        try {

            // 1. 每条原始行变化保持独立 MQ 语义，同一主键走相同 FIFO 消息组。
            for (Dml dml : com.xhj.canal.client.adapter.support.MessageUtil.parse4Dml(message)) {
                byte[] body = DmlCodec.encode(dml).getBytes(StandardCharsets.UTF_8);
                String messageGroup = getMessageGroup(dml);
                com.xhj.mq.model.message.Message mqMessage =
                        new com.xhj.mq.model.message.Message(topic, body, messageGroup);
                SendReceipt sendReceipt = producer.send(mqMessage);
                log.info(
                        "CANAL_MESSAGE_SAVED batchId={} database={} table={} type={} messageId={} messageGroup={}",
                        message.getId(),
                        dml.getDatabase(),
                        dml.getTable(),
                        dml.getType(),
                        sendReceipt.getMessageId(),
                        messageGroup);
            }

            // 2. 这是“采集批次已经送到 MQ”的确认，不是业务消费成功确认。
            callback.commit();
        } catch (Exception exception) {
            callback.rollback();
            throw new IllegalStateException("采集批次发送或源确认失败", exception);
        }
    }

    /**
     * 用长度前缀避免含分隔符的库名/表名/复合主键意外拼成同一个顺序键。
     */
    private String getMessageGroup(Dml dml) {
        List<String> componentList = new ArrayList<>();
        componentList.add(dml.getDatabase());
        componentList.add(dml.getTable());
        Map<String, Object> columnName2ValueMap = dml.getData().get(0);
        for (String pkName : dml.getPkNames()) {
            componentList.add(pkName);
            componentList.add(columnName2ValueMap.get(pkName).toString());
        }
        StringBuilder stringBuilder = new StringBuilder();
        for (String component : componentList) {
            stringBuilder.append(component.length()).append(':').append(component);
        }
        return stringBuilder.toString();
    }
}
