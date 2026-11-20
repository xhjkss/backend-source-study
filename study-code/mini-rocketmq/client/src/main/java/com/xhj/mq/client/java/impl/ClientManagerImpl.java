package com.xhj.mq.client.java.impl;

import static com.xhj.mq.protocol.converter.ClientProtocolConverter.describeFailure;
import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toProtocolDuration;
import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toProtocolQueue;

import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.java.exception.ProxyTimeoutException;
import com.xhj.mq.client.java.route.TopicRouteManager;
import com.xhj.mq.client.java.rpc.RpcClient;
import com.xhj.mq.client.java.rpc.RpcClientImpl;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.route.TopicRouteData;
import com.xhj.mq.protocol.AckMessageRequest;
import com.xhj.mq.protocol.AckMessageResponse;
import com.xhj.mq.protocol.ChangeInvisibleDurationRequest;
import com.xhj.mq.protocol.ChangeInvisibleDurationResponse;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueRequest;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueResponse;
import com.xhj.mq.protocol.HeartbeatRequest;
import com.xhj.mq.protocol.HeartbeatResponse;
import com.xhj.mq.protocol.NotifyClientTerminationRequest;
import com.xhj.mq.protocol.NotifyClientTerminationResponse;
import com.xhj.mq.protocol.ReceiveMessageRequest;
import com.xhj.mq.protocol.ReceiveMessageResponse;
import com.xhj.mq.protocol.Status;
import com.xhj.mq.protocol.converter.ClientProtocolConverter;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * ClientManager
 *
 * @author XJks
 * @description 按远端地址管理通信客户端，使用 Topic 路由选择请求目标；一个实例可以访问多个 Topic。
 * <p>职责对应 RocketMQ ClientManagerImpl 的 RPC 客户端管理与 ClientImpl 的调用编排；
 * Topic 缓存单独交给 {@link TopicRouteManager}。本例不复制 SDK 的路由发现、故障转移或自动重发。
 * <p>调用链：{@link com.xhj.mq.client.java.impl.producer.ProducerImpl#send(Message)} → {@link #getTopicRouteData(String)} 取得候选节点
 * → {@link RpcClientImpl#sendMessage}。领取按队列选地址，确认与续期按凭据中的队列回到原节点。
 * <p>
 * TODO:通信客户端以远端地址为键，Topic 路由以 Topic 为键；这两个维度分开管理。
 *     同一地址承载多个 Topic 时复用一个 Channel；不同 Topic 可以拥有不同队列、类型、订阅组和候选节点。
 *
 * <p>构造成功后由本对象关闭传入的通信客户端；构造失败时仍由调用方清理。
 * 生产者与消费者可以共享本对象，但须先停止所有消费者再关闭；每个消费者各自持有唤醒队列与工作线程。
 *
 * <p>源码对应分两部分：ClientManagerImpl 按 Endpoints 管理 RpcClient，ClientImpl 按 Topic 取得路由。
 * 本类把这两部分组合成同步调用入口；getRpcClientByQueue、getRpcClientsByRoute 和
 * executeOnAllRpcClients 是本模块自定义方法名，不是上游同名方法。
 *
 *
 * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.ClientManagerImpl#getRpcClient(org.apache.rocketmq.client.java.route.Endpoints) ClientManagerImpl.getRpcClient}。
 * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.ClientImpl#getRouteData(String) ClientImpl.getRouteData}。
 */
public class ClientManagerImpl implements ClientManager {
    /**
     * 远端地址到通信客户端；地址重复会被拒绝，不为每个 Topic 创建一套网络资源。
     * <p>
     * TODO:
     *  <ol>
     *  <li>管理器构造时接管调用方传入的 RpcClient 列表，校验重复 endpoint 后通过 Map.copyOf 固定映射；查询 Topic 不向此 Map 新建客户端。
     *  </li>
     *  <li>应用关闭管理器 → {@link ClientManagerImpl#close() ClientManagerImpl.close} 逐个调用 {@link RpcClientImpl#close() RpcClientImpl.close}；改变的是各客户端资源状态，不会 remove 或 clear 本 Map。
     *  </li>
     *  </ol>
     *  {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#close(Duration) PushConsumerImpl.close} 不关闭共享管理器。多个生产者/消费者可复用这些通道，应先关闭各使用者，再关闭管理器；路由缓存与 endpoint 映射是两个不同层次。
     */
    private final Map<String, RpcClient> endpoint2RpcClient;

    /**
     * 各 Topic 的独立路由缓存，复用上述通信客户端查询。
     */
    private final TopicRouteManager topicRouteManager;

    /**
     * SDK 本地单调时钟，用于计算累计续期时长；不传给远端。
     */
    private final LongSupplier nanoTimeSupplier;

    /**
     * 关闭后拒绝新增操作。
     * <p>
     * TODO:
     *  <ol>
     *  <li>构造时为 false；应用显式 {@link ClientManagerImpl#close() ClientManagerImpl.close} 进入同步关闭方法后先设 true，再逐个关闭通信资源，某节点关闭抛异常也不退回 false。
     *  </li>
     *  <li>发送/领取/结果等 API 经管理器的 ensureOpen 或目标客户端查找检查它；重复 close 看到 true 直接返回。
     *  </li>
     *  </ol>
     *  它表示不再接受新操作，不是原子停止全部并发在途 RPC；也不表示远端 Broker 已停止或其他客户端都完成消费。
     */
    private volatile boolean closed;

    /**
     * 接管固定地址的通信客户端，不绑定任何 Topic。
     */
    public ClientManagerImpl(List<? extends RpcClient> rpcClientList) {
        this(rpcClientList, System::nanoTime);
    }

    /**
     * 测试可注入独立的客户端单调时钟；Broker 可以使用不同的时钟起点。
     */
    public ClientManagerImpl(
            List<? extends RpcClient> rpcClientList, LongSupplier nanoTimeSupplier) {
        if (rpcClientList == null || rpcClientList.isEmpty()) {
            throw new IllegalArgumentException("至少提供一个远端通信客户端");
        }
        this.nanoTimeSupplier = Objects.requireNonNull(nanoTimeSupplier, "clock");
        Map<String, RpcClient> endpoint2RpcClient = new LinkedHashMap<>();
        for (RpcClient client : rpcClientList) {
            Objects.requireNonNull(client, "client");
            if (endpoint2RpcClient.putIfAbsent(client.getEndpoint(), client) != null) {
                throw new IllegalArgumentException("同一管理器不能为相同地址登记多个通信客户端");
            }
        }
        this.endpoint2RpcClient = Map.copyOf(endpoint2RpcClient);
        topicRouteManager = new TopicRouteManager(List.copyOf(rpcClientList));
    }

    /**
     * 查询或读取指定 Topic 的路由；查询不会改变通信客户端的归属。
     */
    public TopicRouteData getTopicRouteData(String topic) throws ClientException {
        ensureOpen();
        return topicRouteManager.getTopicRouteData(topic);
    }

    /**
     * 并发领取的互斥在目标 Broker 内，不在本客户端的线程池内。
     */
    public List<MessageView> receive(
            String group, MessageQueue messageQueue, int maxMessages, long maxBytes)
            throws ClientException {
        return receive(
                getRpcClientByQueue(messageQueue), group, messageQueue, maxMessages, maxBytes);
    }

    /**
     * 确认回到生成凭据的节点，不能仅按队列编号查找连接。
     */
    public void acknowledge(String group, ReceiptHandle receiptHandle) throws ClientException {
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(receiptHandle, "handle");
        acknowledge(getRpcClientByQueue(receiptHandle.getMessageQueue()), group, receiptHandle);
    }

    /**
     * 调整不可见时长必须回到本次领取所属的 Broker；不修改消息正文或尝试次数。
     */
    public ReceiptHandle changeInvisibleDuration(
            String group, ReceiptHandle receiptHandle, long invisibleDurationNanos)
            throws ClientException {
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(receiptHandle, "handle");
        return changeInvisibleDuration(
                getRpcClientByQueue(receiptHandle.getMessageQueue()),
                group,
                receiptHandle,
                invisibleDurationNanos);
    }

    /**
     * 将最终转死信请求送回原消息所属节点，携带 SDK 最终尝试次数；只等待操作状态，不获取死信诊断视图。
     * <p>本例通信定位由本管理器承担；上游由
     * {@link org.apache.rocketmq.client.java.impl.consumer.PushConsumerImpl#forwardMessageToDeadLetterQueue(org.apache.rocketmq.client.java.message.MessageViewImpl) PushConsumerImpl.forwardMessageToDeadLetterQueue}
     * 构造请求并发给消息原端点。这里只复用选址，不做本地次数登记。
     */
    public void forwardMessageToDeadLetterQueue(
            String group, ReceiptHandle receiptHandle, int deliveryAttempt, Throwable throwable)
            throws ClientException {
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(receiptHandle, "handle");
        forwardMessageToDeadLetterQueue(
                getRpcClientByQueue(receiptHandle.getMessageQueue()),
                group,
                receiptHandle,
                deliveryAttempt,
                throwable);
    }

    /**
     * SDK 向承载订阅 Topic 的全部节点登记消费者；部分失败仍继续通知其他节点。
     */
    public void registerConsumer(String topic, String group, String clientId)
            throws ClientException {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(clientId, "clientId");
        HeartbeatRequest request =
                HeartbeatRequest.newBuilder()
                        .setTopic(topic)
                        .setConsumerGroup(group)
                        .setClientId(clientId)
                        .build();
        executeOnAllRpcClients(
                getRpcClientsByRoute(getTopicRouteData(topic)),
                rpcClient -> {
                    com.google.common.util.concurrent.ListenableFuture<HeartbeatResponse>
                            heartbeatResponseFuture = rpcClient.heartbeat(request);
                    return com.google.common.util.concurrent.Futures.transform(
                            heartbeatResponseFuture,
                            HeartbeatResponse::getStatus,
                            com.google.common.util.concurrent.MoreExecutors.directExecutor());
                });
    }

    /**
     * 消费线程全部退出后，SDK 向承载此 Topic 的节点注销本消费者。
     */
    public void unregisterConsumer(String topic, String clientId) throws ClientException {
        Objects.requireNonNull(clientId, "clientId");
        NotifyClientTerminationRequest request =
                NotifyClientTerminationRequest.newBuilder().setClientId(clientId).build();
        executeOnAllRpcClients(
                getRpcClientsByRoute(getTopicRouteData(topic)),
                rpcClient -> {
                    com.google.common.util.concurrent.ListenableFuture<
                                    NotifyClientTerminationResponse>
                            terminationResponseFuture = rpcClient.notifyClientTermination(request);
                    return com.google.common.util.concurrent.Futures.transform(
                            terminationResponseFuture,
                            NotifyClientTerminationResponse::getStatus,
                            com.google.common.util.concurrent.MoreExecutors.directExecutor());
                });
    }

    /**
     * 仅用于客户端计算时间间隔，不是服务端租约时间戳。
     */
    public long nanoTime() {
        return nanoTimeSupplier.getAsLong();
    }

    /**
     * 从本 Topic 的路由取得所有目标客户端，按 Broker 名称稳定排序，不让传入地址顺序影响 FIFO 路由。
     * <p>本例自定义的集合查找方法；与单队列查找 {@link #getRpcClientByQueue(MessageQueue)} 不同，
     * 返回多个承载节点，供普通发送轮询和消费者登记使用，不新建 Channel。
     *
     * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.ClientImpl#getRouteData(String) ClientImpl.getRouteData}。
     *
     * @param topicRouteData 已校验的 Topic 路由
     * @return 按 Broker 名称排序的已有客户端
     */
    public List<RpcClient> getRpcClientsByRoute(TopicRouteData topicRouteData) {
        return topicRouteData.getBrokerName2Endpoint().entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(entry -> getRpcClient(entry.getValue()))
                .toList();
    }

    /**
     * 先验证完整队列身份，再从 Topic 路由取得地址，不按 queueId 猜测节点。
     * <p>
     * TODO:本方法先把队列身份转换为地址，再查已有客户端。对应上游 getRpcClient 的“按地址取客户端”职责，
     *  取得地址后统一进入 {@link #getRpcClient(String)} 查已有客户端；地址列表固定，不延迟创建连接。
     *
     * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.ClientManagerImpl#getRpcClient(org.apache.rocketmq.client.java.route.Endpoints) ClientManagerImpl.getRpcClient}。
     */
    private RpcClient getRpcClientByQueue(MessageQueue messageQueue) throws ClientException {
        TopicRouteData topicRouteData =
                getTopicRouteData(Objects.requireNonNull(messageQueue, "queue").getTopic());
        if (!topicRouteData.getMessageQueues().contains(messageQueue)) {
            throw new IllegalArgumentException("队列不属于当前 Topic 路由");
        }
        return getRpcClient(
                topicRouteData.getBrokerName2Endpoint().get(messageQueue.getBrokerName()));
    }

    /**
     * 遍历全部目标，汇总异常；一个节点失败不能阻止通知其他节点。
     * <p>这是本例的错误汇总循环，不是 RocketMQ 的同名 API，也不是线程池并发执行。
     * {@code Function<RpcClient, ListenableFuture<Status>>} 描述协议动作；本循环等待并检查各目标状态，一个失败不跳过剩余目标。
     *
     * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.ClientImpl#doHeartbeat() ClientImpl.doHeartbeat}。
     * <p>源码对照：{@link org.apache.rocketmq.client.java.impl.ClientImpl#notifyClientTermination() ClientImpl.notifyClientTermination}。
     *
     * @param rpcClientList        本次操作的目标列表；为当前 Topic 的节点，资源关闭另行遍历本管理器拥有的客户端
     * @param rpcOperationFunction 对每个客户端执行一次的动作；优先报告不能按临时 RPC 故障处理的原因，同类保留首个，其余作为 suppressed 保留
     */
    private void executeOnAllRpcClients(
            List<RpcClient> rpcClientList,
            Function<RpcClient, com.google.common.util.concurrent.ListenableFuture<Status>>
                    rpcOperationFunction)
            throws ClientException {
        ClientException clientException = null;
        for (RpcClient rpcClient : rpcClientList) {
            try {
                Status status =
                        ClientImpl.handleClientFuture(rpcOperationFunction.apply(rpcClient));
                ClientImpl.checkResponseStatus(status);
            } catch (ClientException clientException1) {
                if (clientException == null) {
                    clientException = clientException1;
                } else if (clientException instanceof ProxyTimeoutException
                        && !(clientException1 instanceof ProxyTimeoutException)) {
                    clientException1.addSuppressed(clientException);
                    clientException = clientException1;
                } else if (clientException != clientException1) {
                    clientException.addSuppressed(clientException1);
                }
            }
        }
        if (clientException != null) {
            throw clientException;
        }
    }

    /**
     * 关闭后不再获取路由或发起新请求。
     */
    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("客户端管理器已关闭");
        }
    }

    /**
     * 先关闭所有使用者，再关闭每个地址的 Channel；不关闭远端 Broker。
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        RuntimeException failure = null;
        for (RpcClient rpcClient : endpoint2RpcClient.values()) {
            try {
                rpcClient.close();
            } catch (RuntimeException exception) {
                if (failure == null) {
                    failure = exception;
                } else if (failure != exception) {
                    failure.addSuppressed(exception);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    // ==================== 协议请求与同步 API 适配 ====================
    // RpcClient 只返回原始协议 Future；当前同步便捷接口在本层等结果并转换模型。

    /**
     * 当前操作的模型/协议适配：预检、构造请求、等待结果、解释响应。
     */
    private List<MessageView> receive(
            RpcClient rpcClient,
            String group,
            MessageQueue messageQueue,
            int maxMessages,
            long maxBytes)
            throws ClientException {
        // 1. 检查入参：构造请求需要组名和完整队列身份；订阅、批次与容量限制由 Broker 校验。
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(messageQueue, "queue");

        // 2. 构造请求：指明消费者组、目标队列，以及本地缓存还允许接收的条数和字节数。
        com.xhj.mq.protocol.MessageQueue protocolQueue = toProtocolQueue(messageQueue);
        ReceiveMessageRequest request =
                ReceiveMessageRequest.newBuilder()
                        .setConsumerGroup(group)
                        .setMessageQueue(protocolQueue)
                        .setBatchSize(maxMessages)
                        .setMaxBytes(maxBytes)
                        .build();

        // 3. 调用原始协议 RPC，并在公共 SDK 边界等待 Future；不在传输层转换业务异常。
        ReceiveMessageResponse response =
                ClientImpl.handleClientFuture(rpcClient.receiveMessage(request));
        ClientImpl.checkResponseStatus(response.getStatus());

        // 4. 将生成响应转换为 SDK 模型，不共享远端 Java 对象。
        return response.getMessagesList().stream()
                .map(ClientProtocolConverter::toMessageView)
                .toList();
    }

    /**
     * 当前操作的模型/协议适配：预检、构造请求、等待结果、解释响应。
     */
    private void acknowledge(RpcClient rpcClient, String group, ReceiptHandle receiptHandle)
            throws ClientException {
        // 1. 检查入参：需要消费者组和本次领取凭据；凭据是否仍有效由 Broker 判断。
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(receiptHandle, "handle");

        // 2. 构造请求：提交组名和领取令牌，不把确认误写成再次发送消息正文。
        AckMessageRequest request =
                AckMessageRequest.newBuilder()
                        .setConsumerGroup(group)
                        .setReceiptHandle(receiptHandle.getDeliveryId())
                        .build();

        // 3. 调用原始协议 RPC，并在公共 SDK 边界等待 Future；不在传输层转换业务异常。
        AckMessageResponse response = ClientImpl.handleClientFuture(rpcClient.ackMessage(request));
        ClientImpl.checkResponseStatus(response.getStatus());
    }

    /**
     * 当前操作的模型/协议适配：预检、构造请求、等待结果、解释响应。
     */
    private ReceiptHandle changeInvisibleDuration(
            RpcClient rpcClient,
            String group,
            ReceiptHandle receiptHandle,
            long invisibleDurationNanos)
            throws ClientException {
        // 1. 检查入参：组和旧凭据必须存在；不可见时长不是客户端的绝对时间戳。
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(receiptHandle, "handle");

        // 2. 构造请求：把纳秒时长转换为协议 Duration，并携带当前令牌调整不可见期。
        Duration invisibleDuration = Duration.ofNanos(invisibleDurationNanos);
        com.google.protobuf.Duration protocolDuration = toProtocolDuration(invisibleDuration);
        ChangeInvisibleDurationRequest request =
                ChangeInvisibleDurationRequest.newBuilder()
                        .setConsumerGroup(group)
                        .setReceiptHandle(receiptHandle.getDeliveryId())
                        .setInvisibleDuration(protocolDuration)
                        .build();

        // 3. 调用原始协议 RPC，并在公共 SDK 边界等待 Future；不在传输层转换业务异常。
        ChangeInvisibleDurationResponse response =
                ClientImpl.handleClientFuture(rpcClient.changeInvisibleDuration(request));
        ClientImpl.checkResponseStatus(response.getStatus());

        // 4. 将生成响应转换为 SDK 模型，不共享远端 Java 对象。
        return new ReceiptHandle(
                receiptHandle.getMessageQueue(),
                receiptHandle.getOffset(),
                response.getReceiptHandle());
    }

    /**
     * 当前操作的模型/协议适配：预检、构造请求、等待结果、解释响应。
     */
    private void forwardMessageToDeadLetterQueue(
            RpcClient rpcClient,
            String group,
            ReceiptHandle receiptHandle,
            int deliveryAttempt,
            Throwable throwable)
            throws ClientException {
        // 1. 检查入参：组和凭据必须存在；失败诊断可以为空。
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(receiptHandle, "handle");

        if (deliveryAttempt <= 0) {
            throw new IllegalArgumentException("最终处理次数必须为正");
        }

        // 2. 构造请求：提交原领取令牌和诊断，由 Broker 读取原消息并保存死信。
        ForwardMessageToDeadLetterQueueRequest request =
                ForwardMessageToDeadLetterQueueRequest.newBuilder()
                        .setConsumerGroup(group)
                        .setReceiptHandle(receiptHandle.getDeliveryId())
                        .setDeliveryAttempt(deliveryAttempt)
                        .setFailure(describeFailure(throwable))
                        .build();

        // 3. 调用原始协议 RPC，并在公共 SDK 边界等待 Future；不在传输层转换业务异常。
        ForwardMessageToDeadLetterQueueResponse response =
                ClientImpl.handleClientFuture(rpcClient.forwardMessageToDeadLetterQueue(request));
        ClientImpl.checkResponseStatus(response.getStatus());
    }

    /**
     * 按远端地址取得已有 RPC 客户端；单队列与候选节点查找共用此入口，不延迟新建连接。
     */
    public RpcClient getRpcClient(String endpoint) {
        ensureOpen();
        return Objects.requireNonNull(endpoint2RpcClient.get(endpoint), "endpoint");
    }
}
