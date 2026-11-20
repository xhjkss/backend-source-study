package com.xhj.mq.proxy.grpc.v2.route;

import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toProtocolDuration;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.GetConfigRequest;
import com.xhj.mq.protocol.GetConfigResponse;
import com.xhj.mq.protocol.MessageType;
import com.xhj.mq.proxy.common.ProxyException;
import com.xhj.mq.proxy.common.ProxyExceptionCode;
import com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder;

import lombok.extern.slf4j.Slf4j;

import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * RouteActivity
 *
 * @author XJks
 * @description 对照上游同名 Activity，负责请求校验、协议模型转换与核心 Processor 调用。
 * <p>源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.route.RouteActivity}。
 * 官方继承 {@link org.apache.rocketmq.proxy.grpc.v2.AbstractMessagingActivity} 并使用 MessagingProcessor；
 * 本例裁剪该公共父类的设置与通道设施，直接调用同进程 BrokerController 的 Processor。
 */
@Slf4j
public class RouteActivity {
    /**
     * 本地 Broker 装配入口；Activity 不持有投递状态或存储快照。
     */
    private final BrokerController brokerController;

    /**
     * 组装本例的本地 Broker 通道。
     */
    public RouteActivity(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 查询 Topic 路由并合并本例消费配置。
     * 职责参考 {@link org.apache.rocketmq.proxy.grpc.v2.route.RouteActivity#queryRoute(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.QueryRouteRequest)}；本例合并为 getConfig，不是官方同名接口，响应字段也不相同。
     * 本例核心处理：{@link com.xhj.mq.broker.BrokerController#getTopicConfig(String)}；结果交回 Application，状态异常不在此转换成 SDK 异常。
     */
    public CompletableFuture<GetConfigResponse> getConfig(GetConfigRequest request) {
        CompletableFuture<GetConfigResponse> responseFuture = new CompletableFuture<>();
        try {

            // 1. 读取并校验查询输入；空 Topic 是请求参数错误。
            String topicName = request.getTopic();
            if (topicName.isBlank()) {
                throw new IllegalArgumentException("Topic 不能为空");
            }

            // 2. 组合读取固定配置；未知 Topic 对应 RPC 的 NOT_FOUND，不创建默认 Topic。
            BrokerConfig brokerConfig = brokerController.getConfig();
            if (brokerConfig.getTopics().stream()
                    .noneMatch(topic -> topic.getTopicName().equals(topicName))) {
                throw new ProxyException(
                        ProxyExceptionCode.TOPIC_NOT_FOUND, "本节点未承载 Topic：" + topicName);
            }
            TopicConfig topicConfig = brokerController.getTopicConfig(topicName);
            log.info(
                    "RPC_GET_CONFIG topic={} broker={} messageType={} queues={}",
                    topicName,
                    brokerConfig.getBrokerName(),
                    topicConfig.getMessageType(),
                    topicConfig.getQueueCount());
            Set<String> consumerGroupNameSet = brokerController.getConsumerGroups(topicName);

            // 3. 转换结果并组装响应；Broker 不依赖任何生成的协议类型。
            MessageType messageType = MessageType.valueOf(topicConfig.getMessageType().name());
            com.google.protobuf.Duration invisibleDuration =
                    toProtocolDuration(brokerConfig.getInvisibleDuration());
            com.google.protobuf.Duration retryDelay =
                    toProtocolDuration(brokerConfig.getRetryDelay());
            GetConfigResponse response =
                    GetConfigResponse.newBuilder()
                            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, "OK"))
                            .setBrokerName(brokerConfig.getBrokerName())
                            .addAllConsumerGroups(consumerGroupNameSet)
                            .setTopic(topicConfig.getTopicName())
                            .setMessageType(messageType)
                            .setQueueCount(topicConfig.getQueueCount())
                            .setMaxMessageBytes(brokerConfig.getMaxMessageBytes())
                            .setMaxAttempts(brokerConfig.getMaxAttempts())
                            .setInvisibleDuration(invisibleDuration)
                            .setRetryDelay(retryDelay)
                            .build();
            responseFuture.complete(response);

        } catch (Throwable throwable) {
            responseFuture.completeExceptionally(throwable);
        }
        return responseFuture;
    }
}
