package com.xhj.mq.client.java.route;

import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toDuration;

import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.java.exception.NotFoundException;
import com.xhj.mq.client.java.impl.ClientImpl;
import com.xhj.mq.client.java.rpc.RpcClient;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.route.TopicRouteData;
import com.xhj.mq.protocol.GetConfigRequest;
import com.xhj.mq.protocol.GetConfigResponse;
import com.xhj.mq.protocol.MessageType;
import com.xhj.mq.protocol.converter.ClientProtocolConverter;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * TopicRouteManager
 *
 * @author XJks
 * @description 按 Topic 查询并缓存路由，复用已有通信客户端，不创建 Channel。
 * <p>对应 RocketMQ ClientImpl 的 topicRouteCache 职责。本例用固定地址列表逐个查询 GetConfig，
 * 不实现 NameServer、Proxy 路由发现或动态拓扑更新。未承载该 Topic 的节点返回 NOT_FOUND 后跳过；
 * 超时、不可达或其他错误不能伪装成“没有此 Topic”，也不能缓存缺少节点的结果。
 * <p>本例将上游 ClientImpl 的路由职责拆到此类；getTopicRouteData 是同步查询并缓存，不复制上游异步路由刷新流程。
 *
 * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.ClientImpl#getRouteData(String) ClientImpl.getRouteData}。
 */
public final class TopicRouteManager {
    /**
     * ClientManager 持有的固定通信客户端；本管理器不负责关闭它们。
     */
    private final List<RpcClient> rpcClientList;

    /**
     * Topic 到已验证的不可变路由；不同 Topic 独立缓存。
     * <p>
     * TODO:
     *  <ol>
     *  <li>直接查询根入口：应用调用 {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData} → {@link TopicRouteManager#getTopicRouteData TopicRouteManager.getTopicRouteData}；没有 Topic 缓存才进入 {@link TopicRouteManager#loadTopicRoute TopicRouteManager.loadTopicRoute}。
     *  </li>
     *  <li>生产者根入口：{@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send ProducerImpl.send} → {@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send0 ProducerImpl.send0} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData} → {@link TopicRouteManager#getTopicRouteData TopicRouteManager.getTopicRouteData}。
     *  </li>
     *  <li>消费者构造根入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl PushConsumerImpl} 的两个构造重载 → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData} → {@link TopicRouteManager#getTopicRouteData TopicRouteManager.getTopicRouteData}；便捷重载先读取容量，主构造器再取路由，后一次通常命中缓存。
     *  </li>
     *  <li>领取根入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} → 接收线程 {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#runReceiveEventLoop() PushConsumerImpl.runReceiveEventLoop} → {@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#receiveMessage() ProcessQueueImpl.receiveMessage} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#receive(String, MessageQueue, int, long) ClientManagerImpl.receive} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getRpcClientByQueue ClientManagerImpl.getRpcClientByQueue} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData}。
     *  </li>
     *  <li>成功结果根入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} 的消费链 → {@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} 或 {@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage} → {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#ackMessage PushConsumerImpl.ackMessage} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#acknowledge(String, com.xhj.mq.model.message.ReceiptHandle) ClientManagerImpl.acknowledge} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getRpcClientByQueue ClientManagerImpl.getRpcClientByQueue} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData}。
     *  </li>
     *  <li>普通失败根入口：同一 {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} 消费链 → {@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#eraseMessage ProcessQueueImpl.eraseMessage} → {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#changeInvisibleDuration PushConsumerImpl.changeInvisibleDuration} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#changeInvisibleDuration(String, com.xhj.mq.model.message.ReceiptHandle, long) ClientManagerImpl.changeInvisibleDuration} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getRpcClientByQueue ClientManagerImpl.getRpcClientByQueue} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData}。
     *  </li>
     *  <li>FIFO 最终失败根入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} 消费链 → {@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage} → {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#forwardMessageToDeadLetterQueue PushConsumerImpl.forwardMessageToDeadLetterQueue} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#forwardMessageToDeadLetterQueue ClientManagerImpl.forwardMessageToDeadLetterQueue} → 按队列找客户端时经 {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData}；随后 Ack 也复用路由。
     *  </li>
     *  <li>首次登记根入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#registerConsumer ClientManagerImpl.registerConsumer} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData}。缓存登记根入口：同一 start 的接收链 → {@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#cacheMessages ProcessQueueImpl.cacheMessages} → {@link com.xhj.mq.client.java.impl.consumer.ReceiptHandleManager#register ReceiptHandleManager.register} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData}，读取不可见时长。
     *  </li>
     *  <li>后台根入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} 注册周期维护 → 定时线程 {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#runHeartbeatAndReceiptRenewalTask() PushConsumerImpl.runHeartbeatAndReceiptRenewalTask} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#registerConsumer ClientManagerImpl.registerConsumer} 发送心跳，以及 {@link com.xhj.mq.client.java.impl.consumer.ReceiptHandleManager#renewExpiringReceiptHandles() ReceiptHandleManager.renewExpiringReceiptHandles} 读取参数/申请续期；这两条子链都经 {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData}。
     *  </li>
     *  <li>关闭根入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#close(java.time.Duration) PushConsumerImpl.close} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#unregisterConsumer ClientManagerImpl.unregisterConsumer} → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#getTopicRouteData ClientManagerImpl.getTopicRouteData}，定位需要注销的节点。
     *  </li>
     *  <li>真正发布入口：任一缺失链 → 同步 {@link TopicRouteManager#loadTopicRoute TopicRouteManager.loadTopicRoute} 二次检查 → 查询 GetConfig、校验参数/节点身份、组装 TopicRouteData → put(topic, loaded)。并发首次加载在同一管理器锁内串行，已存在结果直接返回。
     *  </li>
     *  </ol>
     *  并非每次 RPC 都更新缓存：快路径只 get，本例没有周期刷新、过期占位或 remove。关闭 ClientManager 不清空这里，但关闭标志仍会拒绝新操作；路由缓存不能绕过资源生命周期。
     */
    private final Map<String, TopicRouteData> topic2Route = new ConcurrentHashMap<>();

    /**
     * 已核对的节点身份；防止同一逻辑 Broker 名称在不同地址被重复使用。
     * <p>
     * TODO:
     *  <ol>
     *  <li>新增根链见 {@link TopicRouteManager#topic2Route TopicRouteManager.topic2Route} 的生产者 send、消费者构造与首次取路由入口 → {@link TopicRouteManager#loadTopicRoute TopicRouteManager.loadTopicRoute}；收集到所有可用节点并校验同 Topic 配置后，在 topicBrokerName2Endpoint.forEach 中 put，记录Broker 名称到远端地址。
     *  </li>
     *  <li>后续另一个 Topic 的首次 {@link TopicRouteManager#loadTopicRoute TopicRouteManager.loadTopicRoute} 先读本 Map 与 {@link TopicRouteManager#endpoint2BrokerName TopicRouteManager.endpoint2BrokerName} 核对双向身份，再登记；已缓存 Topic 的查询不重复写入，冲突会抛异常。
     *  </li>
     *  </ol>
     *  两份 HashMap 仅在 loadTopicRoute 的同一实例锁内访问；它们跨 Topic 共享，不是一条 TCP 连接的状态。没有心跳刷新、节点移除或 close 清空的路径；Topic 路由在后续组装成功后才发布到 topic2Route。
     */
    private final Map<String, String> brokerName2Endpoint = new HashMap<>();

    /**
     * 一个地址首次报告的 Broker 名称；不同 Topic 的查询不能把同一地址解释为不同节点。
     * <p>
     * TODO:
     *  <ol>
     *  <li>新增根链见 {@link TopicRouteManager#topic2Route TopicRouteManager.topic2Route} 的生产者 send、消费者构造与首次取路由入口 → {@link TopicRouteManager#loadTopicRoute TopicRouteManager.loadTopicRoute}；收集到所有可用节点并校验同 Topic 配置后，在 topicBrokerName2Endpoint.forEach 中 put，记录远端地址到 Broker 名称。
     *  </li>
     *  <li>后续另一个 Topic 的首次 {@link TopicRouteManager#loadTopicRoute TopicRouteManager.loadTopicRoute} 先读本 Map 与 {@link TopicRouteManager#brokerName2Endpoint TopicRouteManager.brokerName2Endpoint} 核对双向身份，再登记；已缓存 Topic 的查询不重复写入，冲突会抛异常。
     *  </li>
     *  </ol>
     *  两份 HashMap 仅在 loadTopicRoute 的同一实例锁内访问；它们跨 Topic 共享，不是一条 TCP 连接的状态。没有心跳刷新、节点移除或 close 清空的路径；Topic 路由在后续组装成功后才发布到 topic2Route。
     */
    private final Map<String, String> endpoint2BrokerName = new HashMap<>();

    /**
     * 保存固定地址集合，不立即查询任何 Topic。
     */
    public TopicRouteManager(List<RpcClient> rpcClientList) {
        this.rpcClientList = List.copyOf(rpcClientList);
    }

    /**
     * 首次查询时加载，后续读取同一快照；无效配置与网络失败不会写入缓存。
     */
    public TopicRouteData getTopicRouteData(String topic) throws ClientException {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("Topic 不能为空");
        }
        TopicRouteData cached = topic2Route.get(topic);
        return cached != null ? cached : loadTopicRoute(topic);
    }

    /**
     * 查询全部已配置地址，验证本 Topic 的策略后再发布路由快照。
     */
    private synchronized TopicRouteData loadTopicRoute(String topic) throws ClientException {
        TopicRouteData cached = topic2Route.get(topic);
        if (cached != null) {
            return cached;
        }

        // 1. 只跳过明确报告没有此 Topic 的节点；网络失败必须让本次路由加载失败。
        Map<String, GetConfigResponse> endpoint2Config = new LinkedHashMap<>();
        for (RpcClient client : rpcClientList) {
            try {
                GetConfigResponse config =
                        ClientImpl.handleClientFuture(
                                client.getConfig(
                                        GetConfigRequest.newBuilder().setTopic(topic).build()));
                ClientImpl.checkResponseStatus(config.getStatus());
                validateConfig(topic, config);
                endpoint2Config.put(client.getEndpoint(), config);
            } catch (NotFoundException missingTopicTopicNotFoundException) {
                // 节点明确不承载该 Topic；继续查询其他节点，通信故障则直接向外抛出。
            }
        }
        if (endpoint2Config.isEmpty()) {
            throw new IllegalArgumentException("所有已配置地址均未承载 Topic：" + topic);
        }

        // 2. 同一 Topic 的消费策略必须一致，但不同 Topic 的策略与节点集合可以不同。
        GetConfigResponse referenceConfigResponse = endpoint2Config.values().iterator().next();
        Map<String, String> topicBrokerName2Endpoint = new LinkedHashMap<>();
        List<MessageQueue> messageQueueList = new ArrayList<>();
        for (Map.Entry<String, GetConfigResponse> entry : endpoint2Config.entrySet()) {
            String endpoint = entry.getKey();
            GetConfigResponse config = entry.getValue();
            if (referenceConfigResponse.getMessageType() != config.getMessageType()
                    || referenceConfigResponse.getMaxMessageBytes() != config.getMaxMessageBytes()
                    || referenceConfigResponse.getMaxAttempts() != config.getMaxAttempts()
                    || !referenceConfigResponse
                            .getInvisibleDuration()
                            .equals(config.getInvisibleDuration())
                    || !referenceConfigResponse.getRetryDelay().equals(config.getRetryDelay())
                    || !new HashSet<>(referenceConfigResponse.getConsumerGroupsList())
                            .equals(new HashSet<>(config.getConsumerGroupsList()))) {
                throw new IllegalArgumentException("同一 Topic 在不同 Broker 上的类型或消费参数不一致：" + topic);
            }
            String brokerName = config.getBrokerName();
            if (topicBrokerName2Endpoint.putIfAbsent(brokerName, endpoint) != null
                    || !Objects.equals(
                            endpoint, brokerName2Endpoint.getOrDefault(brokerName, endpoint))
                    || !Objects.equals(
                            brokerName, endpoint2BrokerName.getOrDefault(endpoint, brokerName))) {
                throw new IllegalArgumentException("Broker 名称与地址的对应关系冲突");
            }
            for (int id = 0; id < config.getQueueCount(); id++) {
                messageQueueList.add(new MessageQueue(brokerName, topic, id));
            }
        }

        // 3. 所有校验通过后再记录身份；失败时不留下部分已发布的路由。
        topicBrokerName2Endpoint.forEach(
                (name, endpoint) -> {
                    brokerName2Endpoint.put(name, endpoint);
                    endpoint2BrokerName.put(endpoint, name);
                });
        messageQueueList.sort(
                Comparator.comparing(MessageQueue::getBrokerName)
                        .thenComparingInt(MessageQueue::getQueueId));
        TopicRouteData loaded =
                ClientProtocolConverter.toTopicRouteData(
                        referenceConfigResponse, messageQueueList, topicBrokerName2Endpoint);
        topic2Route.put(topic, loaded);
        return loaded;
    }

    /**
     * 拒绝未知枚举、非法数量和缺失的节点身份，避免把默认值当成有效路由。
     */
    private void validateConfig(String topic, GetConfigResponse config) {
        if (!topic.equals(config.getTopic())
                || config.getBrokerName().isBlank()
                || config.getMessageType() == MessageType.MESSAGE_TYPE_UNSPECIFIED
                || config.getMessageType() == MessageType.UNRECOGNIZED
                || config.getQueueCount() <= 0
                || config.getMaxMessageBytes() <= 0
                || config.getMaxAttempts() <= 0
                || config.getConsumerGroupsList().stream().anyMatch(String::isBlank)
                || toDuration(config.getInvisibleDuration()).isZero()
                || toDuration(config.getRetryDelay()).isZero()) {
            throw new IllegalArgumentException("Broker 返回的 Topic 路由配置不合法");
        }
    }
}
