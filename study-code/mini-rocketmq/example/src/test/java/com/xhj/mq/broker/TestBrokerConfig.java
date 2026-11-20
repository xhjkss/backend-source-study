package com.xhj.mq.broker;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.store.DefaultMessageStore;
import com.xhj.mq.store.MessageStore;
import com.xhj.mq.support.StoreTestUtils;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.ArrayList;
import java.util.List;

/**
 * TestBrokerConfig
 *
 * @author XJks
 * @description 验证配置模型的默认值、输入复制与 Broker 校验边界，配置均在用例现场构造。
 */
public class TestBrokerConfig {
    /**
     * 每个用例独立的真实磁盘目录，由 JUnit 清理。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 不指定的属性沿用框架默认值；每次构造使用独立的存储实例和节点名称。
     */
    @Test
    public void testBuilderPreservesFrameworkDefaults() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName("events")
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> inputTopicConfigList = List.of(eventsTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName("search").topic("events").build();

        List<SubscriptionGroupConfig> inputConsumerGroupConfigList =
                List.of(searchConsumerGroupConfig);

        // 1. 直接读取框架自己的默认设置，不在测试中复制默认重试次数。
        // 这里只读配置，不构造 Broker，不打开默认目录或创建文件。
        BrokerConfig defaults = BrokerConfig.builder().build();
        DefaultMessageStore messageStore2 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig1 =
                BrokerConfig.builder()
                        .messageStore(messageStore2)
                        .topics(inputTopicConfigList)
                        .consumerGroups(inputConsumerGroupConfigList)
                        .build();
        DefaultMessageStore messageStore3 =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig2 =
                BrokerConfig.builder()
                        .messageStore(messageStore3)
                        .topics(inputTopicConfigList)
                        .consumerGroups(inputConsumerGroupConfigList)
                        .build();
        assertEquals(defaults.getMaxAttempts(), brokerConfig1.getMaxAttempts());
        assertEquals(defaults.getInvisibleDuration(), brokerConfig1.getInvisibleDuration());
        assertEquals(
                defaults.getMessageStore().getClass(), brokerConfig1.getMessageStore().getClass());
        assertNotSame(brokerConfig1.getMessageStore(), brokerConfig2.getMessageStore());
        assertNotEquals(brokerConfig1.getBrokerName(), brokerConfig2.getBrokerName());
        assertEquals(inputTopicConfigList, brokerConfig1.getTopics());
        assertEquals(inputConsumerGroupConfigList, brokerConfig1.getConsumerGroups());

        // 2. 显式名称和存储不改变默认处理次数设置，也不替换调用方提供的存储实例。
        MessageStore store = new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig named =
                BrokerConfig.builder()
                        .brokerName("named-broker")
                        .messageStore(store)
                        .topics(inputTopicConfigList)
                        .consumerGroups(inputConsumerGroupConfigList)
                        .build();
        assertEquals("named-broker", named.getBrokerName());
        assertSame(store, named.getMessageStore());
        assertEquals(defaults.getMaxAttempts(), named.getMaxAttempts());
        assertEquals(inputTopicConfigList, named.getTopics());
        assertEquals(inputConsumerGroupConfigList, named.getConsumerGroups());
    }

    /**
     * 指定处理次数只改变这一项；列表按配置语义复制，空订阅保持为空。
     */
    @Test
    public void testExplicitProcessingLimitAndListsArePreserved() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName("events")
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> inputTopicConfigList = List.of(eventsTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName("search").topic("events").build();

        List<SubscriptionGroupConfig> inputConsumerGroupConfigList =
                List.of(searchConsumerGroupConfig);

        // 1. 两个列表都由当前用例提供；处理次数为一次，不隐含更换 Topic 或订阅。
        List<TopicConfig> topicConfigList = new ArrayList<>(inputTopicConfigList);
        List<SubscriptionGroupConfig> consumerGroupConfigList =
                new ArrayList<>(inputConsumerGroupConfigList);
        MessageStore store = new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName("single-attempt")
                        .messageStore(store)
                        .topics(topicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .maxAttempts(1)
                        .build();
        assertEquals(1, brokerConfig.getMaxAttempts());
        assertSame(store, brokerConfig.getMessageStore());
        assertEquals(inputTopicConfigList, brokerConfig.getTopics());
        assertEquals(inputConsumerGroupConfigList, brokerConfig.getConsumerGroups());

        // 2. 调用方后续修改输入列表，不改变已经创建的配置。
        topicConfigList.clear();
        consumerGroupConfigList.clear();
        assertEquals(inputTopicConfigList, brokerConfig.getTopics());
        assertEquals(inputConsumerGroupConfigList, brokerConfig.getConsumerGroups());

        // 3. 空列表就表示没有消费组，配置中不添加默认身份。
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        List<SubscriptionGroupConfig> emptyConsumerGroupConfigList = List.of();

        BrokerConfig producerOnly =
                BrokerConfig.builder()
                        .brokerName("producer-only")
                        .messageStore(messageStore)
                        .topics(inputTopicConfigList)
                        .consumerGroups(emptyConsumerGroupConfigList)
                        .maxAttempts(1)
                        .build();
        assertEquals(List.of(), producerOnly.getConsumerGroups());
    }

    /**
     * 重复订阅和非法次数不由 Builder 修正，仍进入 Broker 的真实校验。
     */
    @Test
    public void testInvalidScenarioInputsReachBrokerValidation() throws Exception {
        // 配置输入：先列出本例使用的主题与消费组订阅。
        TopicConfig eventsTopicConfig =
                TopicConfig.builder()
                        .topicName("events")
                        .messageType(MessageType.NORMAL)
                        .queueCount(1)
                        .build();

        List<TopicConfig> inputTopicConfigList = List.of(eventsTopicConfig);
        SubscriptionGroupConfig searchConsumerGroupConfig =
                SubscriptionGroupConfig.builder().groupName("search").topic("events").build();

        List<SubscriptionGroupConfig> inputConsumerGroupConfigList =
                List.of(searchConsumerGroupConfig);

        // 1. 故意重复同一个组；创建后仍保留两项，由 Broker 拒绝重复定义。
        SubscriptionGroupConfig subscriptionGroupConfig = inputConsumerGroupConfigList.get(0);
        DefaultMessageStore messageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));
        List<SubscriptionGroupConfig> consumerGroupConfigList =
                List.of(subscriptionGroupConfig, subscriptionGroupConfig);

        BrokerConfig duplicate =
                BrokerConfig.builder()
                        .brokerName("duplicate-groups")
                        .messageStore(messageStore)
                        .topics(inputTopicConfigList)
                        .consumerGroups(consumerGroupConfigList)
                        .build();
        assertEquals(2, duplicate.getConsumerGroups().size());
        assertThrows(IllegalArgumentException.class, () -> new BrokerController(duplicate));

        // 2. 零次处理也不被 Builder 改回默认值，避免掩盖被测校验逻辑。
        DefaultMessageStore invalidAttemptsMessageStore =
                new DefaultMessageStore(StoreTestUtils.createDirectory(temporary));

        BrokerConfig invalidAttempts =
                BrokerConfig.builder()
                        .brokerName("invalid-attempts")
                        .messageStore(invalidAttemptsMessageStore)
                        .topics(inputTopicConfigList)
                        .consumerGroups(inputConsumerGroupConfigList)
                        .maxAttempts(0)
                        .build();
        assertEquals(0, invalidAttempts.getMaxAttempts());
        assertThrows(IllegalArgumentException.class, () -> new BrokerController(invalidAttempts));
    }
}
