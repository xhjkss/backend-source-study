package com.xhj.mq.client.java.impl.producer;

import com.google.common.hash.Hashing;
import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.exception.InternalErrorException;
import com.xhj.mq.client.java.impl.ClientImpl;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.rpc.RpcClient;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.model.route.TopicRouteData;
import com.xhj.mq.protocol.SendMessageRequest;
import com.xhj.mq.protocol.SendMessageResponse;
import com.xhj.mq.protocol.converter.ClientProtocolConverter;
import com.xhj.mq.protocol.converter.ProtocolValueConverter;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * ProducerImpl
 * <p>
 * 源码对照：{@link org.apache.rocketmq.client.java.impl.producer.ProducerImpl}。
 *
 * @author XJks
 * @description 对照官方 ProducerImpl.send/send0：发送前查路由、选择目标、构造请求并解释发送结果。
 * <p>保留应用契约与实现分离；当前固定地址路由使用原有轮询/SipHash，不复制动态发现和故障切换重发。
 * TODO:发送只执行一次。deadline 或网络失败不证明 Broker 没有写入，不能自动换一个节点补发。
 * <p>
 * TODO:
 *  <ol>
 *  <li>生产者构造时为空。唯一写入根入口：应用 {@link ProducerImpl#send ProducerImpl.send} → {@link ProducerImpl#send0 ProducerImpl.send0}，NORMAL/DELAY 分支先 computeIfAbsent 为 Topic 建 AtomicInteger(0)，再 getAndIncrement 取本次旧值并递增。
 *  </li>
 *  <li>同一 {@link ProducerImpl#send0 ProducerImpl.send0} 之后才调用 RpcClient.sendMessage；RPC 失败/超时不把计数退回，也不因此自动换节点重发。FIFO 分支按 messageGroup 哈希，不读写本 Map。
 *  </li>
 *  </ol>
 *  这是选择候选 Broker 的本地游标，不是消息编号，也不是 Broker 内 TopicState.nextQueueId 的队列游标。并发写依靠 ConcurrentHashMap + AtomicInteger；当前实现不删除或清空此 Map。
 */
public class ProducerImpl extends ClientImpl implements Producer {
    private final Map<String, AtomicInteger> topic2NextBroker = new ConcurrentHashMap<>();

    public ProducerImpl(ClientManager clientManager) {
        super(clientManager);
    }

    @Override
    public SendReceipt send(Message message) throws ClientException {
        return send0(Objects.requireNonNull(message, "message"));
    }

    /**
     * 对应上游 send0 的单次发送组织；截取当前支持的一条普通/FIFO/延迟消息路径。
     *
     * TODO:消息组的第一段路由发生在此处：应用 send → send0 → 读取 Message.messageGroup，先选 Broker，再把相同值写进 SendMessageRequest.message。
     *   FIFO 按 UTF-8 消息组做 SipHash 后对候选 Broker 数取模；普通/延迟消息走本地轮询。它没有把 messageGroup 改成 consumerGroup。
     *   同一 Topic、同一消息组在候选节点及排序不变时选同一 Broker；多个生产者仍需按业务顺序发起请求，键相同不会替应用把并发发送恢复成业务先后。
     */
    protected SendReceipt send0(Message message) throws ClientException {

        // 1. SDK 按消息的 Topic 查路由，再按 FIFO 消息组或轮询规则选择一个 Broker。

        Objects.requireNonNull(message, "message");
        TopicRouteData topicRouteData = clientManager.getTopicRouteData(message.getTopic());
        List<RpcClient> candidateRpcClientList = clientManager.getRpcClientsByRoute(topicRouteData);
        int index;
        if (topicRouteData.getMessageType() == MessageType.FIFO) {
            if (message.getMessageGroup() == null) {
                throw new IllegalArgumentException("FIFO 必须指定 messageGroup");
            }
            // 对照 SDK PublishingLoadBalancer：消息组先按 UTF-8 做 SipHash，再对候选数取模。
            long hash =
                    Hashing.sipHash24()
                            .hashBytes(message.getMessageGroup().getBytes(StandardCharsets.UTF_8))
                            .asLong();
            index = Math.floorMod(hash, candidateRpcClientList.size());
        } else {
            index =
                    Math.floorMod(
                            topic2NextBroker
                                    .computeIfAbsent(message.getTopic(), key -> new AtomicInteger())
                                    .getAndIncrement(),
                            candidateRpcClientList.size());
        }

        // 2. 只向选中的 Broker 发送本次请求，不因响应超时自动换节点重发。
        // TODO:仅调用一次 Send。超时可能已经写入，不能换一个 Broker 重发来掩盖不确定结果。
        RpcClient rpcClient = candidateRpcClientList.get(index);
        com.xhj.mq.protocol.Message protocolMessage =
                ProtocolValueConverter.toProtocolMessage(message);
        SendMessageRequest request =
                SendMessageRequest.newBuilder().setMessage(protocolMessage).build();
        SendMessageResponse response =
                ClientImpl.handleClientFuture(rpcClient.sendMessage(request));
        ClientImpl.checkResponseStatus(response.getStatus());
        if (!response.hasReceipt()) {
            throw new InternalErrorException("Broker 成功响应缺少发送回执", null);
        }
        return ClientProtocolConverter.toSendReceipt(response.getReceipt());
    }
}
