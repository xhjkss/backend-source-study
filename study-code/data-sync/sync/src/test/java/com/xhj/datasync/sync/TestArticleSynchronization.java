package com.xhj.datasync.sync;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.alibaba.otter.canal.protocol.ClientIdentity;
import com.xhj.canal.adapter.launcher.loader.AdapterProcessor;
import com.xhj.canal.client.adapter.OuterAdapter;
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
import com.xhj.datasync.application.dao.ArticleDao;
import com.xhj.datasync.application.service.ArticleService;
import com.xhj.datasync.model.document.ArticleDocument;
import com.xhj.datasync.model.entity.ArticleEntity;
import com.xhj.datasync.sync.adapter.ArticleAdapter;
import com.xhj.datasync.sync.lucene.LuceneArticleDocumentSearchService;
import com.xhj.mq.broker.BrokerController;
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
import com.xhj.mq.proxy.grpc.GrpcServer;
import com.xhj.mq.store.DefaultMessageStore;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * TestArticleSynchronization
 *
 * @author XJks
 * @description SQL 文章变化经 mini-canal、真实 TCP 的 mini-rocketmq，最终成为可查询的 Lucene 文档。
 * TODO:JUnit 线程只准备环境、提交业务任务、等待最终查询结果；不逐层放行或检查内部队列。
 *   业务线程执行 ArticleService，Parser、Canal 发布器、Broker 和 PushConsumer 使用各自已有线程。
 *   两个客户端独立管理 gRPC 通道；不为一次 start 调用再包装一个无实际职责的线程。
 * <p>源根链：{@link ArticleService#update(ArticleEntity)} → {@link ArticleDao#update(ArticleEntity)}
 * → H2 Trigger 记录同事务日志 → Canal/MQ；目标根链：{@link AdapterProcessor#consume}
 * → {@link ArticleAdapter#sync(List)} → {@link LuceneArticleDocumentSearchService#apply} → 根据 Dml 行数据调用
 * {@link LuceneArticleDocumentSearchService#save(ArticleDocument)} 或
 * {@link LuceneArticleDocumentSearchService#delete(long)} →
 * {@link LuceneArticleDocumentSearchService#commit()}。增量目标不回查源端 DAO。
 * @see ArticleAdapter
 * @see LuceneArticleDocumentSearchService
 * @see H2RowChangeTrigger
 */
public class TestArticleSynchronization {
    /**
     * 临时管理 Broker 与 Lucene 的磁盘目录。
     */
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    /**
     * Canal 采集实例名。
     */
    private static final String DESTINATION = "article-source";

    /**
     * 源文章表，目标按配置筛选事件，不引用源 DAO 常量。
     */
    private static final String TABLE = "article";

    /**
     * H2 默认 schema，对应 Dml.database，不是采集实例名。
     */
    private static final String DATABASE = "public";

    /**
     * Canal 发布文章行变化的主题。
     */
    private static final String TOPIC = "article-changes";

    /**
     * 维护文章搜索索引这一消费用途。
     */
    private static final String GROUP = "article-search";

    /**
     * 等待业务任务完成及最终搜索收敛的上限，不是固定休眠。
     */
    private static final Duration WAIT = Duration.ofSeconds(20);

    /**
     * 每个业务操作或独立事务自行取得连接。
     */
    private JdbcDataSource dataSource;

    /**
     * 环境连接仅建表并保持内存数据库存活，不交给其他线程使用。
     */
    private Connection databaseConnection;

    /**
     * 独立业务角色，不承担 Canal 或 MQ 的后台工作。
     */
    private ExecutorService businessExecutor;

    /**
     * 源端 SQL 业务入口，不交给目标适配器。
     */
    private ArticleService articleService;

    /**
     * 目标适配器，交给现有 AdapterProcessor。
     */
    private ArticleAdapter articleAdapter;

    /**
     * Lucene 目录由测试关闭，Writer 先于目录关闭。
     */
    private Directory directory;

    /**
     * 实际的索引写入和查询实现。
     */
    private LuceneArticleDocumentSearchService articleDocumentSearchService;

    /**
     * 独立采集实例的生命周期入口，测试在全量完成后才启动。
     */
    private CanalController canalController;

    /**
     * 发布器领取源批次所用的嵌入式服务。
     */
    private CanalServerWithEmbedded canalServer;

    /**
     * 选择 destination 的源订阅身份，不是 MQ 消费组。
     */
    private ClientIdentity clientIdentity;

    /**
     * Broker 内核及磁盘存储的所有者。
     */
    private BrokerController brokerController;

    /**
     * 使用系统分配的 TCP 端口。
     */
    private GrpcServer grpcServer;

    /**
     * Canal 生产者独立使用的客户端管理器。
     */
    private ClientManager producerClientManager;

    /**
     * 索引消费者独立使用的客户端管理器。
     */
    private ClientManager consumerClientManager;

    /**
     * 仅供 Canal 发布器发送消息，ArticleService 不持有它。
     */
    private Producer producer;

    /**
     * 消费工作线程与 FIFO 消息组调度配置。
     */
    private ConsumerConfig consumerConfig;

    // ==================== 环境组装：保持各角色的依赖与所有权可见 ====================

    /**
     * 直接组装真实服务，不创建自定义同步框架或便于测试的 Broker 接口。
     */
    @Before
    public void setUp() throws Exception {
        // 1. 准备源数据库与同事务日志前提；这不是 H2 原生 binlog。
        dataSource = new JdbcDataSource();
        dataSource.setURL(
                "jdbc:h2:mem:article_" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE");
        databaseConnection = dataSource.getConnection();
        try (Statement statement = databaseConnection.createStatement()) {
            statement.execute(
                    "CREATE TABLE article (id BIGINT PRIMARY KEY, title VARCHAR(255) NOT NULL, published BOOLEAN NOT NULL)");
            statement.execute(
                    "CREATE TABLE canal_change_log (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body CLOB NOT NULL)");
            statement.execute(
                    "CREATE TRIGGER article_changes AFTER INSERT, UPDATE, DELETE ON article FOR EACH ROW CALL '"
                            + H2RowChangeTrigger.class.getName()
                            + "'");
        }
        businessExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> new Thread(runnable, "article-business"));

        // 2. 源业务只依赖 JDBC；目标只依赖行事件和搜索实现，不互相注入 Service。
        ArticleDao articleDao = new ArticleDao(dataSource);
        articleService = new ArticleService(articleDao);
        directory = FSDirectory.open(temporaryFolder.newFolder("index").toPath());
        articleDocumentSearchService = new LuceneArticleDocumentSearchService(directory);
        articleDocumentSearchService.commit();
        articleAdapter = new ArticleAdapter(DATABASE, TABLE, articleDocumentSearchService);

        // 3. Canal 自有 Parser、Sink、Store 与 Meta；此时只组装，不启动采集。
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
        clientIdentity = new ClientIdentity(DESTINATION, (short) 1);

        // 4. FIFO 主题由 Canal 按表和主键设置 messageGroup；业务层不自行加文章锁。
        TopicConfig topicConfig =
                TopicConfig.builder().topicName(TOPIC).messageType(MessageType.FIFO).build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder().groupName(GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore =
                new DefaultMessageStore(temporaryFolder.newFolder("broker").toPath());
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName("article-broker")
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
     * 用例先关闭发布器和消费者，这里再关闭其依赖；数据库与目录最后回收。
     */
    @After
    public void tearDown() throws Exception {
        try (Directory indexDirectory = directory;
             LuceneArticleDocumentSearchService searchService = articleDocumentSearchService;
             Connection connection = databaseConnection;
             BrokerController broker = brokerController;
             GrpcServer server = grpcServer;
             ClientManager producerManager = producerClientManager;
             ClientManager consumerManager = consumerClientManager;
             CanalController controller = canalController) {
            if (businessExecutor != null) {
                businessExecutor.shutdownNow();
                assertTrue(
                        businessExecutor.awaitTermination(WAIT.toMillis(), TimeUnit.MILLISECONDS));
            }
        }
    }

    // ==================== 先为已有文章建索引，再同步后续文章变化 ====================

    /**
     * 先读取数据库中全部已发布文章建立 Lucene 索引，再通过 Canal 和 MQ 同步新增、修改、下架和删除。
     * 同时验证回滚的源事务不会改变最终搜索结果。
     * TODO:业务任务完成与索引提交之间存在异步处理阶段；结果断言等待搜索状态收敛，不代表两端同事务提交。
     */
    @Test(timeout = 60000)
    public void testRebuildArticleIndexAndSynchronizeChanges() throws Exception {
        // 1. 业务任务准备初始文章；此时没有并发写入或增量消费，直接编排离线读取和建索引。
        Future<?> rebuildFuture =
                businessExecutor.submit(
                        () -> {
                            articleService.create(new ArticleEntity(1L, "lucene first", true));
                            articleService.create(new ArticleEntity(2L, "canal entry", true));
                            articleService.create(new ArticleEntity(3L, "mq entry", true));
                            articleService.create(new ArticleEntity(4L, "draft entry", false));

                            // 初始业务写入已完成，尚无并发写入或消费；下面才是离线读取与目标初始化。
                            articleDocumentSearchService.deleteAll();
                            List<ArticleEntity> articleEntityList = articleService.listAll();
                            for (ArticleEntity articleEntity : articleEntityList) {
                                if (articleEntity.isPublished()) {
                                    ArticleDocument articleDocument =
                                            new ArticleDocument(
                                                    articleEntity.getId(),
                                                    articleEntity.getTitle());
                                    articleDocumentSearchService.save(articleDocument);
                                }
                            }
                            articleDocumentSearchService.commit();
                            return null;
                        });
        rebuildFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        List<ArticleDocument> articleDocumentList = articleDocumentSearchService.searchAll(10);
        assertEquals(3, articleDocumentList.size());
        assertEquals(
                Set.of(
                        new ArticleDocument(1L, "lucene first"),
                        new ArticleDocument(2L, "canal entry"),
                        new ArticleDocument(3L, "mq entry")),
                new HashSet<>(articleDocumentList));

        // 2. 消费者注册业务适配器，发布器复用已有 Producer；没有另造文章队列。
        canalController.start();
        AdapterProcessor adapterProcessor = new AdapterProcessor(List.of(articleAdapter));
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
                             16,
                             Duration.ofMillis(10))) {
            pushConsumer.start();
            canalMQStarter.start();

            // 3. 仅发出业务操作，不等待内部批次、回执或局部消费进度。
            Future<?> businessFuture =
                    businessExecutor.submit(
                            () -> {
                                articleService.update(
                                        new ArticleEntity(1L, "lucene refreshed", true));
                                articleService.update(new ArticleEntity(2L, "canal entry", false));
                                articleService.deleteById(3L);
                                articleService.create(new ArticleEntity(5L, "lucene canal", true));

                                // 独立业务事务回滚：文章与 Trigger 日志都不能作为已提交变化传播。
                                try (Connection connection = dataSource.getConnection();
                                     Statement statement = connection.createStatement()) {
                                    connection.setAutoCommit(false);
                                    statement.executeUpdate(
                                            "UPDATE article SET title='rolled back' WHERE id=1");
                                    connection.rollback();
                                }
                                return null;
                            });
            businessFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            // 4. 数据库已经提交不代表索引已同步，只等待最终搜索结果收敛。
            Set<ArticleDocument> expectedArticleDocumentSet =
                    Set.of(
                            new ArticleDocument(1L, "lucene refreshed"),
                            new ArticleDocument(5L, "lucene canal"));
            await().atMost(WAIT)
                    .untilAsserted(
                            () -> {
                                List<ArticleDocument> actualArticleDocumentList =
                                        articleDocumentSearchService.searchAll(10);
                                assertEquals(2, actualArticleDocumentList.size());
                                assertEquals(
                                        expectedArticleDocumentSet,
                                        new HashSet<>(actualArticleDocumentList));
                                assertTrue(
                                        articleDocumentSearchService
                                                .searchByTitleTerm("first", 10)
                                                .isEmpty());
                                assertEquals(
                                        expectedArticleDocumentSet,
                                        new HashSet<>(
                                                articleDocumentSearchService.searchByTitleTerm(
                                                        "lucene", 10)));
                            });
        }
    }

    // ==================== 消费者处理消息失败后，SDK 重试并继续处理后续消息 ====================

    /**
     * 让消费者第一次调用文章适配器时抛出异常，验证 SDK 重试后继续同步文章变化。
     * 异常发生在实际写入 Lucene 之前；本例不模拟磁盘故障。
     */
    @Test(timeout = 60000)
    public void testRetryArticleConsumptionWhenAdapterFails() throws Exception {
        // 1. 让消费者第一次处理消息时抛出异常，之后正常调用文章适配器；重试仍由真实 SDK 负责。
        AtomicBoolean failFirstConsumeAtomicBoolean = new AtomicBoolean(true);
        OuterAdapter outerAdapter =
                dmlList -> {
                    if (failFirstConsumeAtomicBoolean.getAndSet(false)) {
                        throw new IllegalStateException("模拟消费者第一次处理文章变化时失败");
                    }
                    articleAdapter.sync(dmlList);
                };
        AdapterProcessor adapterProcessor = new AdapterProcessor(List.of(outerAdapter));
        CanalRocketMQProducer canalRocketMQProducer = new CanalRocketMQProducer(producer, TOPIC);
        canalController.start();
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
                             16,
                             Duration.ofMillis(10))) {
            pushConsumer.start();
            canalMQStarter.start();

            // 2. 新增文章后修改标题，消费者按消息顺序把各次变化写入 Lucene，不回查源数据库。
            Future<?> businessFuture =
                    businessExecutor.submit(
                            () -> {
                                articleService.create(new ArticleEntity(1L, "lucene before", true));
                                articleService.update(new ArticleEntity(1L, "lucene after", true));
                                return null;
                            });
            businessFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            // 3. 只检查最终内容与数量；不观察 MQ 内部领取次数或指定确认顺序。
            await().atMost(WAIT)
                    .untilAsserted(
                            () -> {
                                assertFalse(failFirstConsumeAtomicBoolean.get());
                                assertEquals(
                                        List.of(new ArticleDocument(1L, "lucene after")),
                                        articleDocumentSearchService.searchAll(10));
                                assertTrue(
                                        articleDocumentSearchService
                                                .searchByTitleTerm("before", 10)
                                                .isEmpty());
                                assertEquals(
                                        List.of(new ArticleDocument(1L, "lucene after")),
                                        articleDocumentSearchService.searchByTitleTerm(
                                                "after", 10));
                            });
        }
    }
}
