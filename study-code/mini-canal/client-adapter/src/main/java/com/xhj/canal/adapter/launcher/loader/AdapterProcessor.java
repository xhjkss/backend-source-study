package com.xhj.canal.adapter.launcher.loader;

import com.xhj.canal.client.adapter.OuterAdapter;
import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.canal.client.adapter.support.DmlCodec;
import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.MessageView;

import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * AdapterProcessor
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.adapter.launcher.loader.AdapterProcessor} 的 writeOut/适配器同步职责。
 * <p>接收输入改为已有 mini-rocketmq SDK 回调，不再复制原版 getMessage/ack 轮询桥、重试线程或失败后继续确认的配置。
 * 本实现中的多个 OuterAdapter 按列表串行执行；SDK 可以并发调用不同消息组，适配器自行满足其共享资源线程安全。
 * <p>
 * TODO:数据写入成功后本方法才返回 SUCCESS；SDK 随后确认 MQ 消息。
 *   这与 CanalMQStarter 已经确认源日志是两个独立动作；一个适配器成功另一个失败时，SDK 重试会再次调用前一个，目标操作需幂等。
 * <p>
 * TODO:本类属于接收侧框架，由接收应用组装并注册给 MQ SDK；它不读取 H2，也不管理源批次。
 *   根入口：组装方创建本类并传给 PushConsumer → PushConsumer.start → SDK 领取并提交消费任务
 *   → {@link #consume(MessageView)} → {@link DmlCodec#decode(String)} → {@link #writeOut(List)}
 *   → {@link OuterAdapter#sync(List)} → 目标处理成功后返回 SUCCESS → SDK 请求 Broker 确认。
 *   outerAdapterList 是构造时固定的依赖；每条消息的 Dml 是新建局部对象。
 *   目标 Map/数据库属于 OuterAdapter 实现，不是本类字段；本类没有自有的同步进度表或凭据缓存。
 */
@Slf4j
public final class AdapterProcessor implements MessageListener {
    /**
     * 本消费用途绑定的同步目标，不是额外的消息队列。
     */
    private final List<OuterAdapter> outerAdapterList;

    /**
     * 固定本消费实例的目标列表，不启动后台线程。
     */
    public AdapterProcessor(List<OuterAdapter> outerAdapterList) {
        this.outerAdapterList = List.copyOf(outerAdapterList);
        if (this.outerAdapterList.isEmpty()) {
            throw new IllegalArgumentException("至少需要一个同步适配器");
        }
    }

    /**
     * SDK 工作线程解释 JSON 事件，成功完成同步后才向 SDK 返回成功。
     *
     * <p>上游入口：{@link com.alibaba.otter.canal.adapter.launcher.loader.AdapterProcessor#process()}。这是接收职责的对应，不是同名接口；本例由MQ SDK回调替代原类自己的process轮询线程。
     */
    @Override
    public ConsumeResult consume(MessageView messageView) {
        String json = new String(messageView.getMessage().getBody(), StandardCharsets.UTF_8);
        Dml dml = DmlCodec.decode(json);
        writeOut(List.of(dml));
        log.info(
                "CANAL_TARGET_APPLIED database={} table={} type={} messageId={} awaitingSdkAck=true",
                dml.getDatabase(),
                dml.getTable(),
                dml.getType(),
                messageView.getMessageId());
        return ConsumeResult.SUCCESS;
    }

    /**
     * 保留原版 writeOut 核心入口，不复制配置分组和无需求的内部并发。
     *
     * <p>上游入口：{@link com.alibaba.otter.canal.adapter.launcher.loader.AdapterProcessor#writeOut(java.util.List)}。原参数元素为CommonMessage，本例已在consume解码为Dml，保留目标调用职责，省略组间执行器。
     */
    public void writeOut(List<Dml> dmlList) {
        for (OuterAdapter outerAdapter : outerAdapterList) {
            outerAdapter.sync(dmlList);
        }
    }
}
