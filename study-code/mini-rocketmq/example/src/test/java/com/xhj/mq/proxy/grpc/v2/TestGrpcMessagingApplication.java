package com.xhj.mq.proxy.grpc.v2;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import com.google.protobuf.ByteString;
import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.Message;
import com.xhj.mq.protocol.SendMessageRequest;
import com.xhj.mq.protocol.SendMessageResponse;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.support.StoreTestUtils;

import io.grpc.stub.StreamObserver;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.ArrayList;
import java.util.List;

/**
 * TestGrpcMessagingApplication
 *
 * @author XJks
 * @description 直接观察一元 RPC 的响应生命周期；真实网络通信由 {@link com.xhj.mq.client.java.rpc.TestGrpcMessaging} 验证。
 * <p>阅读入口：{@link GrpcMessagingApplication#sendMessage(SendMessageRequest, StreamObserver)}。
 * 请求已经是生成类型，业务方法只负责读取请求并通过 observer 返回结果。
 */
public class TestGrpcMessagingApplication {
    /**
     * 每个用例独立的真实磁盘目录，由 JUnit 清理。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 事件消息使用的 Topic。
     */
    private static final String TOPIC = "events";

    /**
     * 本类主要消费者组的名称。
     */
    private static final String CONSUMER_GROUP = "search";

    /**
     * 对照同一发送接口的失败与成功：每次 RPC 只走一个结束出口。
     */
    @Test
    public void testSendMessageReportsErrorOrCompletesWithOneResponse() throws Exception {
        TopicConfig topicConfig = TopicConfig.builder().topicName(TOPIC).build();
        SubscriptionGroupConfig consumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName(CONSUMER_GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore1 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .messageStore(messageStore1)
                        .topic(topicConfig)
                        .consumerGroup(consumerGroupConfig)
                        .build();

        try (BrokerController brokerController = new BrokerController(brokerConfig)) {
            GrpcMessagingApplication grpcMessagingApplication =
                    GrpcMessagingApplication.create(brokerController);

            // 1. 空请求返回业务 BAD_REQUEST，unary RPC 本身正常完成；不伪装成网络错误。
            ResponseObserver rejected = new ResponseObserver();
            grpcMessagingApplication.sendMessage(SendMessageRequest.getDefaultInstance(), rejected);
            assertEquals(List.of("onNext", "onCompleted"), rejected.eventList);
            Assert.assertNull(rejected.throwable);
            assertEquals(Code.BAD_REQUEST, rejected.response.getStatus().getCode());
            assertEquals(0, brokerController.getStoredMessageCount());

            // 2. 修正请求后发起另一次调用，用新的 observer 记录响应和完成的先后。
            ByteString body = ByteString.copyFromUtf8("文章 42 已更新");
            Message protocolMessage = Message.newBuilder().setTopic(TOPIC).setBody(body).build();
            SendMessageRequest request =
                    SendMessageRequest.newBuilder().setMessage(protocolMessage).build();
            ResponseObserver accepted = new ResponseObserver();
            grpcMessagingApplication.sendMessage(request, accepted);
            assertEquals(List.of("onNext", "onCompleted"), accepted.eventList);
            assertNotNull(accepted.response);
            assertEquals(Code.OK, accepted.response.getStatus().getCode());
            assertTrue(accepted.response.hasReceipt());
            assertEquals(TOPIC, accepted.response.getReceipt().getMessageQueue().getTopic());
            assertEquals(0, accepted.response.getReceipt().getOffset());
            assertEquals(1, brokerController.getStoredMessageCount());
        }
    }

    /**
     * 只记录服务方法发出的通知，便于断言生命周期；不是另一个 RPC 框架。
     */
    private static final class ResponseObserver implements StreamObserver<SendMessageResponse> {
        /**
         * 通知发生的顺序。
         */
        private final List<String> eventList = new ArrayList<>();

        /**
         * 本次调用返回的生成类型响应。
         */
        private SendMessageResponse response;

        /**
         * 失败通知携带的原因。
         */
        private Throwable throwable;

        /**
         * 记录一条响应，不表示 RPC 已结束。
         */
        @Override
        public void onNext(SendMessageResponse response) {
            eventList.add("onNext");
            this.response = response;
        }

        /**
         * 记录失败终止。
         */
        @Override
        public void onError(Throwable throwable) {
            eventList.add("onError");
            this.throwable = throwable;
        }

        /**
         * 记录正常终止。
         */
        @Override
        public void onCompleted() {
            eventList.add("onCompleted");
        }
    }
}
