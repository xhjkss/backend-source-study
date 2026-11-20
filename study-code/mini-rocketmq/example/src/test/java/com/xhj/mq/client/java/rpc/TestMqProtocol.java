package com.xhj.mq.client.java.rpc;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Timestamp;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.protocol.AckMessageRequest;
import com.xhj.mq.protocol.ChangeInvisibleDurationRequest;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueRequest;
import com.xhj.mq.protocol.GetConfigResponse;
import com.xhj.mq.protocol.HeartbeatRequest;
import com.xhj.mq.protocol.MQService;
import com.xhj.mq.protocol.MessageType;
import com.xhj.mq.protocol.MessageView;
import com.xhj.mq.protocol.ReceiveMessageRequest;
import com.xhj.mq.protocol.ReceiveMessageResponse;
import com.xhj.mq.protocol.SendMessageRequest;
import com.xhj.mq.protocol.Status;
import com.xhj.mq.protocol.converter.BrokerProtocolConverter;
import com.xhj.mq.protocol.converter.ClientProtocolConverter;
import com.xhj.mq.protocol.converter.ProtocolValueConverter;

import org.junit.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * TestMqProtocol
 *
 * @author XJks
 * @description 从生产者发送内容、Broker 返回结果到消费者确认，验证协议保留每一步真正使用的数据。
 * <p>通过 {@link ProtocolValueConverter}、{@link BrokerProtocolConverter} 和
 * {@link ClientProtocolConverter} 对照普通 Java 模型与 {@link MQService} 生成模型。
 * Protobuf 负责字节编解码；这些转换只处理对象字段和边界校验。
 */
public class TestMqProtocol {

    /**
     * 事件消息使用的 Topic。
     */
    private static final String EVENTS_TOPIC = "events";

    /**
     * 协议往返测试中的文章变更 Topic。
     */
    private static final String ARTICLE_CHANGES_TOPIC = "article-changes";

    /**
     * FIFO 路由测试使用的消息组。
     */
    private static final String MESSAGE_GROUP = "article-42";

    /**
     * 第一个 Broker 的逻辑名称。
     */
    private static final String FIRST_BROKER_NAME = "broker-a";

    /**
     * 第二个 Broker 的逻辑名称。
     */
    private static final String SECOND_BROKER_NAME = "broker-b";

    // ==================== 接口结构与编号 ====================

    /**
     * 核对 RPC 的请求与响应结构：接口类型、单条与批量边界、生产者输入、Broker 结果和重试参数。
     */
    @Test
    public void testRpcDefinitionsSeparateRequestsAndBrokerResults() throws Exception {
        // 1. 每个 RPC 使用可识别的请求与响应类型。
        {
            // 1.1. 读取生成的服务描述，观察每个 RPC 接收和返回的类型。
            Descriptors.ServiceDescriptor messagingServiceDescriptor =
                    MQService.getDescriptor().findServiceByName("MessagingService");

            // 1.2. 当前协议列出八个操作，逐个核对它的请求和响应类型。
            assertEquals(8, messagingServiceDescriptor.getMethods().size());
            for (String methodName :
                    List.of(
                            "SendMessage",
                            "ReceiveMessage",
                            "AckMessage",
                            "ChangeInvisibleDuration",
                            "ForwardMessageToDeadLetterQueue",
                            "Heartbeat",
                            "NotifyClientTermination",
                            "GetConfig")) {
                Descriptors.MethodDescriptor methodDescriptor =
                        messagingServiceDescriptor.findMethodByName(methodName);
                assertNotNull(methodName, methodDescriptor);
                assertEquals(methodName + "Request", methodDescriptor.getInputType().getName());
                assertEquals(methodName + "Response", methodDescriptor.getOutputType().getName());
            }
        }

        // 2. 单条发送和确认与批量领取采用不同结构。
        {
            // 2.1. 发送请求使用单个 message，发送响应使用单个 receipt；确认请求携带一份领取令牌。
            Descriptors.Descriptor sendMessageDescriptor = SendMessageRequest.getDescriptor();
            assertFalse(sendMessageDescriptor.findFieldByName("message").isRepeated());
            assertNull(sendMessageDescriptor.findFieldByName("messages"));
            assertEquals(
                    Descriptors.FieldDescriptor.Type.STRING,
                    AckMessageRequest.getDescriptor().findFieldByName("receipt_handle").getType());
            assertNull(AckMessageRequest.getDescriptor().findFieldByName("entries"));

            // 2.2. 真正实现的批量领取仍然保留列表，列表中的元素是 Broker 的领取结果。
            Descriptors.FieldDescriptor messagesFieldDescriptor =
                    ReceiveMessageResponse.getDescriptor().findFieldByName("messages");
            assertTrue(messagesFieldDescriptor.isRepeated());
            assertEquals(MessageView.getDescriptor(), messagesFieldDescriptor.getMessageType());
        }

        // 3. 生产者输入与 Broker 生成的保存位置和领取凭据分开。
        {
            // 3.1. 消息体包含主题和正文；主题和消费者组名称按字符串传输。
            Descriptors.Descriptor messageDescriptor = com.xhj.mq.protocol.Message.getDescriptor();
            assertEquals(
                    Descriptors.FieldDescriptor.Type.STRING,
                    messageDescriptor.findFieldByName("topic").getType());
            assertEquals(
                    Descriptors.FieldDescriptor.Type.STRING,
                    ReceiveMessageRequest.getDescriptor()
                            .findFieldByName("consumer_group")
                            .getType());
            assertNull(messageDescriptor.findFieldByName("message_id"));
            assertNull(messageDescriptor.findFieldByName("receipt_handle"));

            // 3.2. Broker 的返回结果包含消息编号与本次领取凭据，不让生产者指定这些值。
            assertNotNull(MessageView.getDescriptor().findFieldByName("message_id"));
            assertNotNull(MessageView.getDescriptor().findFieldByName("receipt_handle"));

            // 3.3. 配置只向客户端公开需要的策略；存储实现和容量不出现在网络协议中。
            assertNull(GetConfigResponse.getDescriptor().findFieldByName("capacity"));
            assertNull(GetConfigResponse.getDescriptor().findFieldByName("max_stored_bytes"));
            assertNull(GetConfigResponse.getDescriptor().findFieldByName("message_store"));
            assertTrue(
                    GetConfigResponse.getDescriptor()
                            .findFieldByName("consumer_groups")
                            .isRepeated());
            assertTrue(MQService.getDescriptor().getOptions().getJavaMultipleFiles());

            // 3.4. 心跳同时说明实例、组与 Topic；Broker 据此验证静态订阅，而不是凭心跳创建订阅。
            Descriptors.Descriptor heartbeatDescriptor = HeartbeatRequest.getDescriptor();
            assertEquals(1, heartbeatDescriptor.findFieldByName("consumer_group").getNumber());
            assertEquals(2, heartbeatDescriptor.findFieldByName("client_id").getNumber());
            assertEquals(3, heartbeatDescriptor.findFieldByName("topic").getNumber());
            assertEquals(
                    Descriptors.FieldDescriptor.Type.STRING,
                    heartbeatDescriptor.findFieldByName("topic").getType());
        }

        // 4. 重试请求只携带对应操作真正需要的参数。
        {
            // 4.1. 普通失败只报告失败原因；下一次尝试次数由 Broker 在重新领取时增加。
            Descriptors.Descriptor changeInvisibleDurationDescriptor =
                    ChangeInvisibleDurationRequest.getDescriptor();
            assertNotNull(changeInvisibleDurationDescriptor.findFieldByName("consumer_group"));
            assertNotNull(changeInvisibleDurationDescriptor.findFieldByName("receipt_handle"));
            assertNotNull(changeInvisibleDurationDescriptor.findFieldByName("invisible_duration"));
            assertNull(changeInvisibleDurationDescriptor.findFieldByName("failure"));
            assertNull(changeInvisibleDurationDescriptor.findFieldByName("delivery_attempt"));

            // 4.2. FIFO 只在最终转死信时报告本地次数，不提供逐次登记接口。
            Descriptors.Descriptor forwardMessageToDeadLetterQueueDescriptor =
                    ForwardMessageToDeadLetterQueueRequest.getDescriptor();
            assertEquals(
                    1,
                    com.xhj.mq.protocol.ForwardMessageToDeadLetterQueueResponse.getDescriptor()
                            .getFields()
                            .size());
            assertNotNull(
                    forwardMessageToDeadLetterQueueDescriptor.findFieldByName("delivery_attempt"));
            assertEquals(
                    3,
                    forwardMessageToDeadLetterQueueDescriptor
                            .findFieldByName("delivery_attempt")
                            .getNumber());
        }
    }

    /**
     * 所有消息字段使用连续编号，消息类型枚举也保持明确的零值与连续编号。
     */
    @Test
    public void testProtocolFieldAndMessageTypeNumbers() throws Exception {
        // 1. 每条消息独立检查字段编号。
        {
            // 1.1. 从唯一的描述文件读取全部消息，而不是手工挑选少数请求。
            for (Descriptors.Descriptor message : MQService.getDescriptor().getMessageTypes()) {
                // 1.2. 声明顺序就是本教学协议的编号顺序；集合字段也只占一个编号。
                for (int index = 0; index < message.getFields().size(); index++) {
                    assertEquals(
                            message.getFullName(),
                            index + 1,
                            message.getFields().get(index).getNumber());
                }
            }
        }

        // 2. 消息类型的未指定值为零，已支持的类型编号连续。
        {
            // 2.1. 按本例枚举声明顺序从零开始编号；零表示尚未指定类型。
            assertEquals(0, MessageType.MESSAGE_TYPE_UNSPECIFIED.getNumber());
            assertEquals(1, MessageType.NORMAL.getNumber());
            assertEquals(2, MessageType.FIFO.getNumber());
            assertEquals(3, MessageType.DELAY.getNumber());

            // 2.2. 没填写类型不是普通消息；客户端连接时会校验并拒绝未指定类型。
            assertEquals(
                    MessageType.MESSAGE_TYPE_UNSPECIFIED,
                    GetConfigResponse.newBuilder()
                            .setStatus(Status.newBuilder().setCode(Code.OK).build())
                            .build()
                            .getMessageType());
        }
    }

    // ==================== 发送、领取与死信的数据形式 ====================

    /**
     * 先验证生产者提交内容的字节序列化，再验证 Broker 返回保存回执的完整队列身份。
     */
    @Test
    public void testSentMessageAndReceiptSerialization() throws Exception {
        // 1. 发送内容保留 Topic、正文与可选的消息组，非法空消息组被拒绝。
        {
            // 1.1. 普通消息没有 FIFO 分组；未设置不能悄悄变成空字符串分组。
            Message message = new Message(ARTICLE_CHANGES_TOPIC, new byte[] {1, 2, 3});
            com.xhj.mq.protocol.Message encoded = ProtocolValueConverter.toProtocolMessage(message);
            assertFalse(encoded.hasMessageGroup());
            assertEquals(
                    message,
                    ProtocolValueConverter.toMessage(
                            com.xhj.mq.protocol.Message.parseFrom(encoded.toByteArray())));

            // 1.2. FIFO 消息保留文章编号分组；消费者组不放在这个字段中。
            Message grouped = new Message(ARTICLE_CHANGES_TOPIC, new byte[] {4, 5}, MESSAGE_GROUP);
            com.xhj.mq.protocol.Message parsed =
                    com.xhj.mq.protocol.Message.parseFrom(
                            ProtocolValueConverter.toProtocolMessage(grouped).toByteArray());
            assertTrue(parsed.hasMessageGroup());
            assertEquals(MESSAGE_GROUP, parsed.getMessageGroup());
            assertEquals(grouped, ProtocolValueConverter.toMessage(parsed));
            assertArrayEquals(grouped.getBody(), parsed.getBody().toByteArray());

            // 1.3. 显式填写空分组不是未填写，Java 消息的业务校验会拒绝它。
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        com.xhj.mq.protocol.Message protocolMessage =
                                encoded.toBuilder().setMessageGroup("").build();
                        ProtocolValueConverter.toMessage(protocolMessage);
                    });
        }

        // 2. 保存回执保留 Broker、Topic、队列和偏移，同号队列不会混淆。
        {
            // 2.1. 两个 Broker 都有队列 0，不能只用 queue_id 区分消息位置。
            for (String broker : List.of(FIRST_BROKER_NAME, SECOND_BROKER_NAME)) {
                SendReceipt receipt =
                        new SendReceipt(
                                "message-" + broker,
                                new MessageQueue(broker, ARTICLE_CHANGES_TOPIC, 0),
                                0);

                // 2.2. 生产者解析 Broker 返回的回执，完整保留节点、主题和队列编号。
                com.xhj.mq.protocol.SendReceipt parsedSendReceipt =
                        com.xhj.mq.protocol.SendReceipt.parseFrom(
                                BrokerProtocolConverter.toProtocolSendReceipt(receipt)
                                        .toByteArray());
                assertEquals(receipt, ClientProtocolConverter.toSendReceipt(parsedSendReceipt));
            }
        }
    }

    /**
     * 领取结果保留消息、队列位置和本次凭据，optional 区分未提供偏移与明确提供偏移零。
     */
    @Test
    public void testReceivedMessageAndOptionalOffsetSerialization() throws Exception {
        // 1. 完整领取结果经过 Protobuf 字节往返，缺少位置或凭据时拒绝转换。
        {
            // 1.1. 第一条记录位于队列 0 的位置 0；消息编号与领取凭据是两个不同标识。
            Message message = new Message(ARTICLE_CHANGES_TOPIC, new byte[] {1, 2});
            MessageQueue messageQueue =
                    new MessageQueue(FIRST_BROKER_NAME, ARTICLE_CHANGES_TOPIC, 0);
            ReceiptHandle receiptHandle = new ReceiptHandle(messageQueue, 0, "delivery-1");
            com.xhj.mq.model.message.MessageView messageView2 =
                    new com.xhj.mq.model.message.MessageView(
                            "message-1", message, receiptHandle, 1);

            // 1.2. Broker 生成响应，Protobuf 编解码，消费者 SDK 恢复普通 Java 领取结果。
            MessageView encoded = BrokerProtocolConverter.toProtocolMessageView(messageView2);
            MessageView parsedMessageView = MessageView.parseFrom(encoded.toByteArray());
            assertEquals(messageView2, ClientProtocolConverter.toMessageView(parsedMessageView));
            assertEquals(FIRST_BROKER_NAME, parsedMessageView.getBrokerName());
            assertTrue(parsedMessageView.hasQueueOffset());
            assertEquals(0, parsedMessageView.getQueueOffset());

            // 1.3. Broker 漏传位置或凭据时，SDK 拒绝结果，不能错误确认第一条记录。
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        MessageView messageView =
                                parsedMessageView.toBuilder().clearQueueOffset().build();
                        ClientProtocolConverter.toMessageView(messageView);
                    });
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        MessageView messageView =
                                parsedMessageView.toBuilder().clearReceiptHandle().build();
                        ClientProtocolConverter.toMessageView(messageView);
                    });
        }

        // 2. 单独对照 optional 的未设置与零值，检查字段存在性不能丢失。
        {
            // 2.1. 没有设置位置时，getter 返回 0，但 has 方法返回 false。
            MessageView missingMessageView = MessageView.newBuilder().build();
            assertFalse(missingMessageView.hasQueueOffset());
            assertEquals(0L, missingMessageView.getQueueOffset());

            // 2.2. 第一条记录的位置也是 0；经过字节序列化与解析后仍保留“已设置”。
            MessageView messageView = MessageView.newBuilder().setQueueOffset(0).build();

            MessageView messageView1 = MessageView.parseFrom(messageView.toByteArray());
            assertTrue(messageView1.hasQueueOffset());
            assertEquals(0L, messageView1.getQueueOffset());

            // 2.3. clear 不只是把数字置零，而是同时移除存在标记。
            MessageView clearedOffsetMessageView =
                    messageView1.toBuilder().clearQueueOffset().build();

            assertFalse(clearedOffsetMessageView.hasQueueOffset());
        }
    }

    // ==================== 时间、时长与错误信息的转换 ====================

    /**
     * 首次可领取时间在 Java 毫秒值和 Timestamp 之间保持一致；非法或不能精确表示的输入被拒绝。
     */
    @Test
    public void testDeliveryTimestampConversion() throws Exception {
        // 1. 有效日期时间转换后保留毫秒值。
        {
            // 1.1. 选择模拟纪元时间并保留 123 毫秒余数；只验证单位转换，不与当前日期比较。
            Instant deliveryTime =
                    Instant.ofEpochMilli(Duration.ofDays(1).plusMillis(123).toMillis());
            Message message = Message.scheduled(EVENTS_TOPIC, new byte[] {1}, deliveryTime);

            // 1.2. 编码后检查秒和纳秒，再解码回原来的毫秒值。
            com.xhj.mq.protocol.Message encoded = ProtocolValueConverter.toProtocolMessage(message);
            assertTrue(encoded.hasDeliveryTimestamp());
            assertEquals(
                    deliveryTime.getEpochSecond(), encoded.getDeliveryTimestamp().getSeconds());
            assertEquals(123_000_000, encoded.getDeliveryTimestamp().getNanos());
            assertEquals(
                    message.getDeliveryTimestamp(),
                    ProtocolValueConverter.toMessage(encoded).getDeliveryTimestamp());
        }

        // 2. 非法范围或不足一毫秒的时间不能被静默截断。
        {
            // 2.1. 一纳秒精度不能存入毫秒模型；nanos 也不能超出一秒范围。
            for (int nanos : new int[] {1, -1, 1_000_000_000}) {
                Timestamp invalidTimestamp =
                        Timestamp.newBuilder().setSeconds(1).setNanos(nanos).build();
                com.xhj.mq.protocol.Message encoded =
                        com.xhj.mq.protocol.Message.newBuilder()
                                .setTopic(EVENTS_TOPIC)
                                .setDeliveryTimestamp(invalidTimestamp)
                                .build();
                assertThrows(
                        IllegalArgumentException.class,
                        () -> ProtocolValueConverter.toMessage(encoded));
            }

            // 2.2. Timestamp 的秒数有规定范围，不能把任意 long 当成合法日期。
            Timestamp outOfRangeTimestamp =
                    Timestamp.newBuilder().setSeconds(253_402_300_800L).build();
            com.xhj.mq.protocol.Message encoded =
                    com.xhj.mq.protocol.Message.newBuilder()
                            .setTopic(EVENTS_TOPIC)
                            .setDeliveryTimestamp(outOfRangeTimestamp)
                            .build();
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ProtocolValueConverter.toMessage(encoded));
        }
    }

    /**
     * 不可见时长用 Duration 传输；它不是 nanoTime 的跨进程绝对读数。
     */
    @Test
    public void testInvisibleDurationPreservesNanoseconds() throws Exception {
        // 1. 秒和不足一秒的纳秒都需要保留；零时长也能正常表示。
        for (Duration duration : List.of(Duration.ZERO, Duration.ofSeconds(10, 123))) {
            assertEquals(
                    duration,
                    ProtocolValueConverter.toDuration(
                            ProtocolValueConverter.toProtocolDuration(duration)));
        }

        // 2. 本例的期限不接受负数或不规范的 nanos，不依赖 Java 自动归一化。
        assertThrows(
                IllegalArgumentException.class,
                () -> ProtocolValueConverter.toProtocolDuration(Duration.ofNanos(-1)));
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    com.google.protobuf.Duration protocolDuration =
                            com.google.protobuf.Duration.newBuilder()
                                    .setNanos(1_000_000_000)
                                    .build();
                    ProtocolValueConverter.toDuration(protocolDuration);
                });
    }

    /**
     * 网络只携带诊断文字；客户端持有的 Throwable 不会成为远端 Java 对象。
     */
    @Test
    public void testFailureDescriptionPreservesTypeAndLimitsLength() throws Exception {
        // 1. 本地异常转换成类型与消息，便于在死信中定位业务错误。
        IllegalStateException illegalStateException = new IllegalStateException("文章不存在");
        assertEquals(
                "java.lang.IllegalStateException: 文章不存在",
                ClientProtocolConverter.describeFailure(illegalStateException));
        assertEquals("文章不存在", illegalStateException.getMessage());

        // 2. 未提供异常时传空文字；过长文本最多保留 2048 字符。
        assertEquals("", ClientProtocolConverter.describeFailure(null));
        assertEquals(
                2048,
                ClientProtocolConverter.describeFailure(
                                new IllegalArgumentException("x".repeat(3000)))
                        .length());
    }
}
