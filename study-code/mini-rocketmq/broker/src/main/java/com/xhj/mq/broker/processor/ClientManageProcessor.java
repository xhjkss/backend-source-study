package com.xhj.mq.broker.processor;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.model.consumer.ConsumerRegistration;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;

import lombok.extern.slf4j.Slf4j;

import java.util.Objects;

/**
 * ClientManageProcessor
 *
 * @author XJks
 * @description 按 clientId 登记 Topic/消费组心跳并注销或清理过期实例；不把队列独占分配给某个消费者。
 * <p>源码对照：{@link org.apache.rocketmq.broker.processor.ClientManageProcessor}。
 * 本例不复制 RemotingCommand 与集群设施，直接使用共享消息模型；操作仍由处理器实现，而非回到 Controller 执行业务。
 * TODO:状态修改与磁盘检查点保存统一持有 brokerController 监视器。
 *  这把共享状态锁是本例存储适配，不是官方每队列锁的原样实现；不要给各处理器换成独立锁。
 */
@Slf4j
public class ClientManageProcessor {
    /**
     * 所属 Broker，拥有共享存储、状态和其他处理器。
     */
    protected final BrokerController brokerController;

    /**
     * 对应上游处理器的 Controller 持有关系。
     */
    public ClientManageProcessor(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 登记或续租一个客户端。同组多个实例共同领取；登记不负责分配独占队列。
     * 客户端维护线程重复调用；登记保留时长使用 invisibleDuration，到期后在后续心跳或登记统计中清理，不由独立线程定时删除。
     * <p>RPC 入口：{@link GrpcMessagingApplication#heartbeat}。
     * TODO:
     *  <ol>
     *  <li>唯一请求根入口：{@link com.xhj.mq.proxy.grpc.v2.client.ClientActivity#heartbeat}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#heartBeat}
     *  → getQueueDeliveryStates 校验已有组/订阅
     *  → removeExpiredConsumers
     *  → getClientId2Registration
     *  → put 新登记值。
     *  </li>
     *  </ol>
     *  过期清理发生在新登记最终写入之前；这不是对 group2State 的消费组创建，也不保存消息进度。
     */
    public void heartBeat(String group, String topic, String clientId) {
        synchronized (brokerController) {
            // 1. 消费者为当前客户端选择的 Topic 发心跳，Broker 校验该组确实订阅了它。
            brokerController.getQueueDeliveryStates(
                    group, brokerController.getMessageQueues(topic).get(0));
            if (clientId == null || clientId.isBlank()) {
                throw new IllegalArgumentException("消费者编号不能为空");
            }
            removeExpiredConsumers();
            ConsumerRegistration previousConsumerRegistration =
                    brokerController.getClientId2Registration().get(clientId);
            if (previousConsumerRegistration != null
                    && (!previousConsumerRegistration.getGroup().equals(group)
                            || !previousConsumerRegistration.getTopic().equals(topic))) {
                throw new IllegalArgumentException("同一消费者编号不能切换消费组或 Topic");
            }
            if (previousConsumerRegistration == null
                    && brokerController.getClientId2Registration().size()
                            >= brokerController.getBrokerConfig().getMaxConsumers()) {
                throw new IllegalStateException("消费者登记数量已达上限");
            }
            brokerController
                    .getClientId2Registration()
                    .put(
                            clientId,
                            new ConsumerRegistration(
                                    group,
                                    topic,
                                    brokerController.nanoTime()
                                            + brokerController
                                                    .getBrokerConfig()
                                                    .getInvisibleDuration()
                                                    .toNanos()));
            if (previousConsumerRegistration == null) {
                log.info(
                        "BROKER_CONSUMER_REGISTERED broker={} topic={} group={} clientId={}",
                        brokerController.getBrokerConfig().getBrokerName(),
                        topic,
                        group,
                        clientId);
            }
        }
    }

    /**
     * 注销只移除自己的登记；消息的领取状态保留到确认或过期，不影响其他实例。
     * 重复注销或失联登记已清除时返回成功。
     * <p>RPC 入口：{@link GrpcMessagingApplication#notifyClientTermination}。
     * TODO:
     *  <ol>
     *  <li>唯一请求根入口：{@link com.xhj.mq.proxy.grpc.v2.client.ClientActivity#notifyClientTermination}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#unregisterClient}
     *  → clientId2Registration.remove(clientId)。
     *  </li>
     *  </ol>
     *  只删实例登记，不删组定义、进度或领取身份。
     */
    public void unregisterClient(String clientId) {
        synchronized (brokerController) {
            brokerController.checkBrokerAvailable();
            ConsumerRegistration removedConsumerRegistration =
                    brokerController
                            .getClientId2Registration()
                            .remove(Objects.requireNonNull(clientId, "clientId"));
            if (removedConsumerRegistration != null) {
                log.info(
                        "BROKER_CONSUMER_UNREGISTERED broker={} topic={} group={} clientId={}",
                        brokerController.getBrokerConfig().getBrokerName(),
                        removedConsumerRegistration.getTopic(),
                        removedConsumerRegistration.getGroup(),
                        clientId);
            }
        }
    }

    /**
     * 登记过期不等于处理失败；是否允许重投仍检查具体消息的不可见期限。
     * TODO:
     *  <ol>
     *  <li>心跳请求根入口：{@link com.xhj.mq.proxy.grpc.v2.client.ClientActivity#heartbeat}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#heartBeat}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#removeExpiredConsumers()}
     *  → removeIf(过期)。
     *  </li>
     *  <li>观察 API 根入口：{@link com.xhj.mq.broker.BrokerController#getRegisteredConsumerCount(String)}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#removeExpiredConsumers()}
     *  → removeIf(过期)。
     *  </li>
     *  <li>关闭 API 根入口：{@link com.xhj.mq.broker.BrokerController#close()}
     *  → {@link com.xhj.mq.broker.processor.ClientManageProcessor#removeExpiredConsumers()}
     *  → removeIf(过期)。
     *  </li>
     *  </ol>
     *  没有独立清理线程；时间经过不会自行调用本方法，也不影响消息 handle/批次。
     */
    public void removeExpiredConsumers() {
        long now = brokerController.nanoTime();
        brokerController
                .getClientId2Registration()
                .values()
                .removeIf(registration -> now - registration.getExpiresAt() >= 0);
    }
}
