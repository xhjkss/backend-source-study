package com.xhj.canal.example;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.alibaba.otter.canal.protocol.ClientIdentity;
import com.xhj.canal.adapter.launcher.loader.AdapterProcessor;
import com.xhj.canal.client.adapter.OuterAdapter;
import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.canal.connector.rocketmq.producer.CanalRocketMQProducer;
import com.xhj.canal.deployer.CanalController;
import com.xhj.canal.instance.core.AbstractCanalInstance;
import com.xhj.canal.meta.MemoryMetaManager;
import com.xhj.canal.parse.inbound.h2.H2EventParser;
import com.xhj.canal.server.CanalMQStarter;
import com.xhj.canal.server.embedded.CanalServerWithEmbedded;
import com.xhj.canal.simulator.h2.H2RowChangeTrigger;
import com.xhj.canal.sink.entry.EntryEventSink;
import com.xhj.canal.store.memory.MemoryEventStoreWithBuffer;
import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.client.apis.consumer.PushConsumer;
import com.xhj.mq.client.apis.producer.Producer;
import com.xhj.mq.client.java.impl.ClientManager;
import com.xhj.mq.client.java.impl.ClientManagerImpl;
import com.xhj.mq.client.java.impl.consumer.PushConsumerImpl;
import com.xhj.mq.client.java.impl.producer.ProducerImpl;
import com.xhj.mq.client.java.rpc.RpcClientImpl;
import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.config.ConsumerConfig;
import com.xhj.mq.config.SubscriptionGroupConfig;
import com.xhj.mq.config.TopicConfig;
import com.xhj.mq.model.message.MessageType;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;

import org.h2.jdbcx.JdbcDataSource;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * TestCanalSynchronization
 *
 * @author XJks
 * @description 真实 SQL → Canal → mini-rocketmq → 目标的功能测试，只核对业务输入输出和失败后最终结果。
 * TODO:编排线程一次提交业务任务，采集、发布、Broker 请求处理及 SDK 消费使用自己的线程。
 *   不包装 Sink 观测阶段，不等待内部序号或批次，不规定每次领取/重发的条数；
 *   Awaitility 只等待目标输出满足预期，不控制角色的内部推进。
 *
 * <p>根链：{@link H2RowChangeTrigger#fire(Connection, Object[], Object[])} → {@link H2EventParser}
 * → {@link EntryEventSink} → {@link MemoryEventStoreWithBuffer}；{@link CanalMQStarter}
 * 领取并通过 {@link CanalRocketMQProducer} 发送；SDK 调用 {@link AdapterProcessor}
 * → {@link OuterAdapter#sync(List)} 更新目标，随后自行完成消息确认。
 */
public class TestCanalSynchronization {
    /**
     * Broker 磁盘目录由 JUnit 临时管理。
     */
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    /**
     * 采集实例名，与 MQ 主题分开。
     */
    private static final String DESTINATION = "h2-source";

    /**
     * 接收行变化的 FIFO 主题。
     */
    private static final String TOPIC = "database-changes";

    /**
     * 更新目标用途的消费者组。
     */
    private static final String GROUP = "database-projection";

    /**
     * 业务任务和最终结果的等待上限。
     */
    private static final Duration WAIT = Duration.ofSeconds(15);

    /**
     * 由独立业务任务使用的源数据库。
     */
    private JdbcDataSource dataSource;

    /**
     * 准备环境并保持内存数据库存活，不跨线程执行业务事务。
     */
    private Connection databaseConnection;

    /**
     * 源业务角色的执行器，事务连接由任务自己管理。
     */
    private ExecutorService databaseExecutor;

    /**
     * 采集核心生命周期。
     */
    private CanalController canalController;

    /**
     * MQ 发布器使用的嵌入式源服务。
     */
    private CanalServerWithEmbedded canalServer;

    /**
     * 发布器选择源实例的订阅身份，不是 MQ 组。
     */
    private ClientIdentity clientIdentity;

    /**
     * 独立的 MQ Broker 和网络入口。
     */
    private BrokerController brokerController;

    /**
     * 自动分配端口的真实 gRPC 服务。
     */
    private GrpcServer grpcServer;

    /**
     * 发送侧独立 SDK 连接。
     */
    private ClientManager producerClientManager;

    /**
     * 消费侧独立 SDK 连接。
     */
    private ClientManager consumerClientManager;

    /**
     * 真实 SDK 生产者，由 Canal 发送连接器直接调用。
     */
    private Producer producer;

    /**
     * 两个用例使用相同消费配置，具体业务回调仍在用例现场提供。
     */
    private ConsumerConfig consumerConfig;

    /**
     * 只准备真实服务和依赖，不根据测试场景选择行为，也不插入内部观察器。
     */
    @Before
    public void setUp() throws Exception {

        // 1. 数据库侧前提：H2 不提供 MySQL binlog，Trigger 在同一业务事务中写 JSON 变更记录。
        dataSource = new JdbcDataSource();
        dataSource.setURL(
                "jdbc:h2:mem:canal_" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE");
        databaseConnection = dataSource.getConnection();
        try (Statement statement = databaseConnection.createStatement()) {
            statement.execute(
                    "CREATE TABLE sample_record (id BIGINT PRIMARY KEY, content VARCHAR(200), enabled BOOLEAN NOT NULL)");
            statement.execute(
                    "CREATE TABLE canal_change_log (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body CLOB NOT NULL)");
            statement.execute(
                    "CREATE TRIGGER sample_record_changes AFTER INSERT, UPDATE, DELETE ON sample_record FOR EACH ROW CALL '"
                            + H2RowChangeTrigger.class.getName()
                            + "'");
        }
        databaseExecutor =
                Executors.newSingleThreadExecutor(runnable -> new Thread(runnable, "h2-business"));

        // 2. 真实组件直接连接；Controller 启动后 Parser 自行采集，不等待测试逐层放行。
        MemoryEventStoreWithBuffer eventStore = new MemoryEventStoreWithBuffer(64);
        MemoryMetaManager metaManager = new MemoryMetaManager();
        EntryEventSink entryEventSink = new EntryEventSink(eventStore);
        H2EventParser h2EventParser =
                new H2EventParser(DESTINATION, dataSource, entryEventSink, 10);
        AbstractCanalInstance canalInstance =
                new AbstractCanalInstance(
                        DESTINATION, h2EventParser, entryEventSink, eventStore, metaManager);
        canalServer = new CanalServerWithEmbedded(destination -> canalInstance);
        canalController = new CanalController(canalServer, List.of(DESTINATION));
        canalController.start();
        clientIdentity = new ClientIdentity(DESTINATION, (short) 1);

        // 3. Broker 与两端 SDK 使用真实网络；不额外创建线程只调用一次服务 start。
        TopicConfig topicConfig =
                TopicConfig.builder().topicName(TOPIC).messageType(MessageType.FIFO).build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder().groupName(GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore =
                new DefaultMessageStore(temporaryFolder.newFolder("broker").toPath());
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName("canal-broker")
                        .messageStore(messageStore)
                        .topic(topicConfig)
                        .consumerGroup(subscriptionGroupConfig)
                        .build();
        brokerController = new BrokerController(brokerConfig);
        grpcServer = new GrpcServer(brokerController, 0).start();
        Duration rpcTimeout = Duration.ofSeconds(3);
        producerClientManager =
                new ClientManagerImpl(
                        List.of(new RpcClientImpl("127.0.0.1", grpcServer.getPort(), rpcTimeout)));
        consumerClientManager =
                new ClientManagerImpl(
                        List.of(new RpcClientImpl("127.0.0.1", grpcServer.getPort(), rpcTimeout)));
        producer = new ProducerImpl(producerClientManager);
        consumerConfig =
                ConsumerConfig.builder()
                        .consumeWorkerThreadCount(2)
                        .fifoConsumeAccelerator(true)
                        .build();
    }

    /**
     * 用例先关闭发布器和消费者；这里回收业务任务及其余服务，数据库最后关闭。
     */
    @After
    public void tearDown() throws Exception {
        try (Connection connection = databaseConnection;
             BrokerController broker = brokerController;
             GrpcServer server = grpcServer;
             ClientManager producerManager = producerClientManager;
             ClientManager consumerManager = consumerClientManager;
             CanalController controller = canalController) {
            if (databaseExecutor != null) {
                databaseExecutor.shutdownNow();
                assertTrue(
                        databaseExecutor.awaitTermination(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            }
        }
    }

    // ==================== 正常输入最终成为目标结果 ====================

    /**
     * 连续提交增改删并回滚一次修改；目标应按已提交事件更新，不能出现回滚事件。
     */
    @Test(timeout = 60000)
    public void testSynchronizeCommittedChanges() throws Exception {

        // 1. 目标业务更新行 Map，并保留实际接收的事件作为输出；不读取 Canal/MQ 内部状态。
        Map<Long, Map<String, Object>> id2RowMap = new ConcurrentHashMap<>();
        List<Dml> appliedDmlList = new CopyOnWriteArrayList<>();
        OuterAdapter outerAdapter =
                dmlList -> {
                    for (Dml dml : dmlList) {
                        Map<String, Object> columnName2ValueMap = dml.getData().get(0);
                        long id = ((Number) columnName2ValueMap.get("id")).longValue();
                        if ("DELETE".equals(dml.getType())) {
                            id2RowMap.remove(id);
                        } else {
                            id2RowMap.put(id, columnName2ValueMap);
                        }
                        appliedDmlList.add(dml);
                    }
                };
        AdapterProcessor adapterProcessor = new AdapterProcessor(List.of(outerAdapter));
        CanalRocketMQProducer canalRocketMQProducer = new CanalRocketMQProducer(producer, TOPIC);
        try (PushConsumer pushConsumer =
                     new PushConsumerImpl(
                             consumerClientManager,
                             TOPIC,
                             GROUP,
                             adapterProcessor,
                             consumerConfig);
             CanalMQStarter canalMQStarter =
                     new CanalMQStarter(
                             canalServer,
                             clientIdentity,
                             canalRocketMQProducer,
                             8,
                             Duration.ofMillis(10))) {
            pushConsumer.start();
            canalMQStarter.start();

            // 2. 一次提交完整业务任务，业务线程自行处理事务；不在 INSERT/UPDATE 后等待内部阶段。
            Future<Void> databaseFuture =
                    databaseExecutor.submit(
                            () -> {
                                try (Connection connection = dataSource.getConnection();
                                     Statement statement = connection.createStatement()) {
                                    connection.setAutoCommit(false);
                                    statement.executeUpdate(
                                            "INSERT INTO sample_record VALUES (10,'first',TRUE)");
                                    connection.commit();
                                    statement.executeUpdate(
                                            "UPDATE sample_record SET content='second' WHERE id=10");
                                    connection.commit();
                                    statement.executeUpdate(
                                            "UPDATE sample_record SET content='rolled-back' WHERE id=10");
                                    connection.rollback();
                                    statement.executeUpdate(
                                            "DELETE FROM sample_record WHERE id=10");
                                    connection.commit();
                                }
                                return null;
                            });
            databaseFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            // 3. 只等待目标输出：三条已提交事件被应用，删除后无目标行；不规定内部批次和确认顺序。
            await().atMost(WAIT)
                    .untilAsserted(
                            () -> {
                                assertEquals(
                                        List.of("INSERT", "UPDATE", "DELETE"),
                                        appliedDmlList.stream().map(Dml::getType).toList());
                                assertTrue(id2RowMap.isEmpty());
                            });
            Dml updateDml = appliedDmlList.get(1);
            assertEquals("first", updateDml.getOld().get(0).get("content"));
            assertEquals("second", updateDml.getData().get(0).get("content"));
        }
    }

    // ==================== 失败后仍得到正确目标，不限定重试细节 ====================

    /**
     * 发送结果不确定、目标首次处理失败后，整条链路应恢复；重复事件按主键覆盖，不新增目标行。
     */
    @Test(timeout = 60000)
    public void testSynchronizeChangesAfterSendAndTargetFailures() throws Exception {

        // 1. 明确制造两处失败，不设阶段屏障；数据采集和重试仍由真实组件执行。
        Map<Long, Map<String, Object>> id2RowMap = new ConcurrentHashMap<>();
        AtomicBoolean failTargetAtomicBoolean = new AtomicBoolean(true);
        OuterAdapter outerAdapter =
                dmlList -> {
                    if (failTargetAtomicBoolean.getAndSet(false)) {
                        throw new IllegalStateException("实验：目标首次处理失败");
                    }
                    for (Dml dml : dmlList) {
                        Map<String, Object> columnName2ValueMap = dml.getData().get(0);
                        long id = ((Number) columnName2ValueMap.get("id")).longValue();
                        id2RowMap.put(id, columnName2ValueMap);
                    }
                };
        AtomicBoolean failSendAtomicBoolean = new AtomicBoolean(true);
        Producer failingProducer =
                message -> {
                    SendReceipt sendReceipt = producer.send(message);
                    if (failSendAtomicBoolean.getAndSet(false)) {
                        throw new ClientException("实验：MQ已保存但发送调用未取得成功结果", null);
                    }
                    return sendReceipt;
                };
        AdapterProcessor adapterProcessor = new AdapterProcessor(List.of(outerAdapter));
        CanalRocketMQProducer canalRocketMQProducer =
                new CanalRocketMQProducer(failingProducer, TOPIC);
        try (PushConsumer pushConsumer =
                     new PushConsumerImpl(
                             consumerClientManager,
                             TOPIC,
                             GROUP,
                             adapterProcessor,
                             consumerConfig);
             CanalMQStarter canalMQStarter =
                     new CanalMQStarter(
                             canalServer,
                             clientIdentity,
                             canalRocketMQProducer,
                             8,
                             Duration.ofMillis(10))) {
            pushConsumer.start();
            canalMQStarter.start();

            // 2. 发出业务输入，随后只观察结果；不先凑满一个源批次，不断言恰好重发多少条。
            Future<Void> databaseFuture =
                    databaseExecutor.submit(
                            () -> {
                                try (Connection connection = dataSource.getConnection();
                                     Statement statement = connection.createStatement()) {
                                    connection.setAutoCommit(false);
                                    statement.executeUpdate(
                                            "INSERT INTO sample_record VALUES (1,'one',TRUE),(2,'two',TRUE)");
                                    connection.commit();
                                }
                                return null;
                            });
            databaseFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            // 3. 目标最终与输入一致，且两处失败确实发生；不检查 Store、Meta、回执缓存或线程名。
            Map<String, Object> row1 = Map.of("id", 1L, "content", "one", "enabled", true);
            Map<String, Object> row2 = Map.of("id", 2L, "content", "two", "enabled", true);
            Map<Long, Map<String, Object>> expectedId2RowMap = Map.of(1L, row1, 2L, row2);
            await().atMost(WAIT)
                    .untilAsserted(
                            () -> {
                                assertFalse(failSendAtomicBoolean.get());
                                assertFalse(failTargetAtomicBoolean.get());
                                assertEquals(expectedId2RowMap, id2RowMap);
                            });
        }
    }
}
