package com.xhj.canal.example;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.alibaba.otter.canal.protocol.ClientIdentity;
import com.alibaba.otter.canal.protocol.Message;
import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.canal.client.adapter.support.MessageUtil;
import com.xhj.canal.deployer.CanalController;
import com.xhj.canal.instance.core.AbstractCanalInstance;
import com.xhj.canal.meta.MemoryMetaManager;
import com.xhj.canal.parse.inbound.h2.H2EventParser;
import com.xhj.canal.server.embedded.CanalServerWithEmbedded;
import com.xhj.canal.simulator.h2.H2RowChangeTrigger;
import com.xhj.canal.sink.entry.EntryEventSink;
import com.xhj.canal.store.memory.MemoryEventStoreWithBuffer;

import org.h2.jdbcx.JdbcDataSource;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * TestH2EventParser
 *
 * @author XJks
 * @description 从真实 SQL 到嵌入式接收端事件的功能测试，不启动 MQ，不检查 Store/Meta 内部状态。
 * TODO:编排线程提交业务任务并检查接收结果；数据库、Parser、接收端在各自线程执行。
 *   接收端自行循环领取并确认，不等待测试线程逐批放行；receivedDmlList 是接收程序的输出，
 *   不是插在 Sink 旁边的观察通道。测试只等待最终输出满足预期，不用闩锁控制内部时序。
 *
 * <p>输入链：业务 SQL → {@link H2RowChangeTrigger#fire(Connection, Object[], Object[])}
 * → {@link H2EventParser} → {@link EntryEventSink} → {@link MemoryEventStoreWithBuffer}。
 * 输出链：{@link CanalServerWithEmbedded#getWithoutAck(ClientIdentity, int)}
 * → {@link MessageUtil#parse4Dml(Message)} → 接收结果 → {@link CanalServerWithEmbedded#ack(ClientIdentity, long)}。
 */
public class TestH2EventParser {
    /**
     * 本实验的采集实例名，不是表名。
     */
    private static final String DESTINATION = "h2-source";

    /**
     * 等待业务任务和最终结果的上限，不代表固定睡眠时长。
     */
    private static final Duration WAIT = Duration.ofSeconds(15);

    /**
     * 独立内存数据库的数据源。
     */
    private JdbcDataSource dataSource;

    /**
     * 准备表和 Trigger，并维持内存数据库存活；业务任务另开自己的事务连接。
     */
    private Connection databaseConnection;

    /**
     * 执行源业务事务，不与接收线程共享 Connection。
     */
    private ExecutorService databaseExecutor;

    /**
     * 嵌入式接收端长期运行的执行器。
     */
    private ExecutorService sourceClientExecutor;

    /**
     * 接收端任务；结束时取回异常，避免后台失败只表现为结果等待超时。
     */
    private Future<Void> sourceClientFuture;

    /**
     * 采集服务生命周期，由测试组装和关闭。
     */
    private CanalController canalController;

    /**
     * 接收程序实际得到的 Dml 输出，支持接收线程写、编排线程读。
     */
    private List<Dml> receivedDmlList;

    /**
     * 直接组装真实组件；接收端从 Server 获取事件，不包装 Sink 记录阶段。
     */
    @Before
    public void setUp() throws Exception {

        // 1. H2 输入前提：真实行操作通过同事务 Trigger 记录变化，而不是手工向 Parser 喂事件。
        dataSource = new JdbcDataSource();
        dataSource.setURL(
                "jdbc:h2:mem:canal_" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE");
        databaseConnection = dataSource.getConnection();
        try (Statement statement = databaseConnection.createStatement()) {
            statement.execute(
                    "CREATE TABLE sample_detail (owner_id BIGINT, record_key VARCHAR(50), note VARCHAR(100), PRIMARY KEY(owner_id,record_key))");
            statement.execute(
                    "CREATE TABLE canal_change_log (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body CLOB NOT NULL)");
            statement.execute(
                    "CREATE TRIGGER sample_detail_changes AFTER INSERT, UPDATE, DELETE ON sample_detail FOR EACH ROW CALL '"
                            + H2RowChangeTrigger.class.getName()
                            + "'");
        }
        databaseExecutor =
                Executors.newSingleThreadExecutor(runnable -> new Thread(runnable, "h2-business"));
        sourceClientExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> new Thread(runnable, "canal-source-client"));
        receivedDmlList = new CopyOnWriteArrayList<>();

        // 2. 采集组件直接连接；测试不检查缓冲序号、批次容器或解析后的中间节点。
        MemoryEventStoreWithBuffer eventStore = new MemoryEventStoreWithBuffer(64);
        MemoryMetaManager metaManager = new MemoryMetaManager();
        EntryEventSink entryEventSink = new EntryEventSink(eventStore);
        H2EventParser h2EventParser =
                new H2EventParser(DESTINATION, dataSource, entryEventSink, 10);
        AbstractCanalInstance canalInstance =
                new AbstractCanalInstance(
                        DESTINATION, h2EventParser, entryEventSink, eventStore, metaManager);
        CanalServerWithEmbedded canalServer =
                new CanalServerWithEmbedded(destination -> canalInstance);
        canalController = new CanalController(canalServer, List.of(DESTINATION));
        canalController.start();
        ClientIdentity clientIdentity = new ClientIdentity(DESTINATION, (short) 1);

        // 3. 接收端自行领取和确认；空闲时短暂轮询退让，不是测试通过 sleep 猜测处理完成。
        sourceClientFuture =
                sourceClientExecutor.submit(
                        () -> {
                            try {
                                canalServer.subscribe(clientIdentity);
                                while (!Thread.currentThread().isInterrupted()) {
                                    Message message = canalServer.getWithoutAck(clientIdentity, 8);
                                    if (message.getId() == -1) {
                                        TimeUnit.MILLISECONDS.sleep(10);
                                        continue;
                                    }
                                    receivedDmlList.addAll(MessageUtil.parse4Dml(message));
                                    canalServer.ack(clientIdentity, message.getId());
                                }
                            } catch (InterruptedException exception) {
                                Thread.currentThread().interrupt();
                            }
                            return null;
                        });
    }

    /**
     * 先回收业务与接收任务，再停止采集、关闭数据库；资源等待仍有上限。
     */
    @After
    public void tearDown() throws Exception {
        try (Connection connection = databaseConnection;
             CanalController controller = canalController) {
            try {
                if (databaseExecutor != null) {
                    databaseExecutor.shutdownNow();
                    assertTrue(
                            databaseExecutor.awaitTermination(
                                    WAIT.toMillis(), TimeUnit.MILLISECONDS));
                }
            } finally {
                if (sourceClientExecutor != null) {
                    sourceClientExecutor.shutdownNow();
                    assertTrue(
                            sourceClientExecutor.awaitTermination(
                                    WAIT.toMillis(), TimeUnit.MILLISECONDS));
                    if (sourceClientFuture != null) {
                        sourceClientFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                    }
                }
            }
        }
    }

    // ==================== 输入业务事务，检查接收端输出 ====================

    /**
     * 已提交的新增、修改、删除应到达接收端；回滚修改不应成为事件，主键、NULL 和新旧值保持正确。
     */
    @Test(timeout = 60000)
    public void testCaptureCommittedChanges() throws Exception {

        // 1. 一次提交完整业务任务，各事务边界由业务线程自己执行；采集与接收角色自由推进。
        Future<Void> databaseFuture =
                databaseExecutor.submit(
                        () -> {
                            try (Connection connection = dataSource.getConnection();
                                 Statement statement = connection.createStatement()) {
                                connection.setAutoCommit(false);
                                statement.executeUpdate(
                                        "INSERT INTO sample_detail VALUES (7,'key:one',NULL)");
                                connection.commit();
                                statement.executeUpdate(
                                        "UPDATE sample_detail SET note='available' WHERE owner_id=7 AND record_key='key:one'");
                                connection.commit();
                                statement.executeUpdate(
                                        "UPDATE sample_detail SET note='rolled-back' WHERE owner_id=7 AND record_key='key:one'");
                                connection.rollback();
                                statement.executeUpdate(
                                        "DELETE FROM sample_detail WHERE owner_id=7 AND record_key='key:one'");
                                connection.commit();
                            }
                            return null;
                        });
        databaseFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

        // 2. 只等待接收程序得到完整结果；按已提交操作顺序核对输出，不关心中间批次怎样划分。
        await().atMost(WAIT)
                .untilAsserted(
                        () ->
                                assertEquals(
                                        List.of("INSERT", "UPDATE", "DELETE"),
                                        receivedDmlList.stream().map(Dml::getType).toList()));
        Dml insertDml = receivedDmlList.get(0);
        Dml updateDml = receivedDmlList.get(1);
        Dml deleteDml = receivedDmlList.get(2);
        assertEquals(List.of("owner_id", "record_key"), insertDml.getPkNames());
        assertTrue(insertDml.getData().get(0).containsKey("note"));
        assertNull(insertDml.getData().get(0).get("note"));
        assertNull(updateDml.getOld().get(0).get("note"));
        assertEquals("available", updateDml.getData().get(0).get("note"));
        assertEquals(7L, deleteDml.getData().get(0).get("owner_id"));
        assertEquals("key:one", deleteDml.getData().get(0).get("record_key"));
    }
}
