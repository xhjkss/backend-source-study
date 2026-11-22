package com.xhj.datasync.sync;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.alibaba.otter.canal.protocol.ClientIdentity;
import com.xhj.canal.adapter.launcher.loader.AdapterProcessor;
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
import com.xhj.datasync.application.dao.CatalogProductDao;
import com.xhj.datasync.application.dao.InventoryDao;
import com.xhj.datasync.application.dao.MerchantDao;
import com.xhj.datasync.application.dao.ProductVariantDao;
import com.xhj.datasync.application.dao.WarehouseDao;
import com.xhj.datasync.application.service.MallService;
import com.xhj.datasync.model.document.ProductDocument;
import com.xhj.datasync.model.entity.CatalogProductEntity;
import com.xhj.datasync.model.entity.InventoryEntity;
import com.xhj.datasync.model.entity.MerchantEntity;
import com.xhj.datasync.model.entity.ProductVariantEntity;
import com.xhj.datasync.model.entity.WarehouseEntity;
import com.xhj.datasync.sync.adapter.ProductAdapter;
import com.xhj.datasync.sync.lucene.LuceneProductDocumentSearchService;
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
import java.sql.SQLException;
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

/**
 * TestProductSynchronization
 *
 * @author XJks
 * @description 五表商城业务经已有 Canal、MQ 同步为 SKU 搜索文档，只观察输入和最终搜索输出。
 * TODO:编排线程发出完整业务任务，采集、发布、Broker 和消费各用已有独立线程。
 *   源入口 {@link MallService#createProduct} 与 {@link MallService#deleteVariant(long)}
 *   展示多行源事务；目标入口 {@link ProductAdapter#sync(List)} →
 *   {@link LuceneProductDocumentSearchService#apply} → Lucene 关联行查询与商品文档更新
 *   → 目标 save/delete/commit。目标不调用源 DAO，也不把不同表的 FIFO 组解释成全局事务顺序。
 */
public class TestProductSynchronization {
    /**
     * 临时管理 Broker 与 Lucene 的磁盘目录。
     */
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    /**
     * Canal 采集实例名。
     */
    private static final String DESTINATION = "mall-source";

    /**
     * H2 默认 schema，对应 Dml.database，不是采集实例名。
     */
    private static final String DATABASE = "public";

    /**
     * Canal 发布商品行变化的主题。
     */
    private static final String TOPIC = "mall-changes";

    /**
     * 维护商品搜索索引这一消费用途。
     */
    private static final String GROUP = "mall-search";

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
    private MallService mallService;

    /**
     * 目标适配器，交给现有 AdapterProcessor。
     */
    private ProductAdapter productAdapter;

    /**
     * Lucene 目录由测试关闭，Writer 先于目录关闭。
     */
    private Directory directory;

    /**
     * 实际的索引写入和查询实现。
     */
    private LuceneProductDocumentSearchService productDocumentSearchService;

    /**
     * 独立采集实例的生命周期入口。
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
     * 仅供 Canal 发布器发送消息，MallService 不持有它。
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
                "jdbc:h2:mem:mall_" + UUID.randomUUID() + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE");
        databaseConnection = dataSource.getConnection();
        try (Statement statement = databaseConnection.createStatement()) {
            statement.execute(
                    "CREATE TABLE merchant (id BIGINT PRIMARY KEY, name VARCHAR(255) NOT NULL, enabled BOOLEAN NOT NULL)");
            statement.execute(
                    "CREATE TABLE catalog_product (id BIGINT PRIMARY KEY, name VARCHAR(255) NOT NULL, brand VARCHAR(80) NOT NULL, model VARCHAR(80) NOT NULL, internal_note VARCHAR(255) NOT NULL)");
            statement.execute(
                    "CREATE TABLE warehouse (id BIGINT PRIMARY KEY, name VARCHAR(255) NOT NULL, serviceable BOOLEAN NOT NULL)");
            statement.execute(
                    "CREATE TABLE product_variant (id BIGINT PRIMARY KEY, product_id BIGINT NOT NULL REFERENCES catalog_product(id), merchant_id BIGINT NOT NULL REFERENCES merchant(id), merchant_sku VARCHAR(80) NOT NULL, color VARCHAR(80) NOT NULL, price_cent BIGINT NOT NULL CHECK(price_cent>=0), on_sale BOOLEAN NOT NULL)");
            statement.execute(
                    "CREATE TABLE inventory (sku_id BIGINT REFERENCES product_variant(id), warehouse_id BIGINT REFERENCES warehouse(id), on_hand INT NOT NULL CHECK(on_hand>=0), reserved INT NOT NULL CHECK(reserved>=0), PRIMARY KEY(sku_id, warehouse_id))");
            statement.execute(
                    "CREATE TABLE canal_change_log (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, body CLOB NOT NULL)");
            for (String table :
                    List.of(
                            "merchant",
                            "catalog_product",
                            "product_variant",
                            "warehouse",
                            "inventory")) {
                statement.execute(
                        "CREATE TRIGGER "
                                + table
                                + "_changes AFTER INSERT, UPDATE, DELETE ON "
                                + table
                                + " FOR EACH ROW CALL '"
                                + H2RowChangeTrigger.class.getName()
                                + "'");
            }
        }
        businessExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> new Thread(runnable, "mall-business"));

        // 2. 源业务只依赖 JDBC；目标只依赖行事件和搜索实现，不互相注入 Service。
        MerchantDao merchantDao = new MerchantDao();
        CatalogProductDao catalogProductDao = new CatalogProductDao();
        ProductVariantDao productVariantDao = new ProductVariantDao();
        WarehouseDao warehouseDao = new WarehouseDao();
        InventoryDao inventoryDao = new InventoryDao();
        mallService =
                new MallService(
                        dataSource,
                        merchantDao,
                        catalogProductDao,
                        productVariantDao,
                        warehouseDao,
                        inventoryDao);
        directory = FSDirectory.open(temporaryFolder.newFolder("index").toPath());
        productDocumentSearchService = new LuceneProductDocumentSearchService(directory);
        productDocumentSearchService.commit();
        productAdapter = new ProductAdapter(DATABASE, productDocumentSearchService);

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

        // 4. Canal 按源表和主键设置 FIFO 消息组；跨表关联更新由商品索引实现的 apply 监视器保护。
        TopicConfig topicConfig =
                TopicConfig.builder().topicName(TOPIC).messageType(MessageType.FIFO).build();
        SubscriptionGroupConfig subscriptionGroupConfig =
                SubscriptionGroupConfig.builder().groupName(GROUP).topic(TOPIC).build();
        DefaultMessageStore messageStore =
                new DefaultMessageStore(temporaryFolder.newFolder("broker").toPath());
        BrokerConfig brokerConfig =
                BrokerConfig.builder()
                        .brokerName("mall-broker")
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
     * 用例结束前关闭发布器和消费者，这里关闭其依赖；中途重开 Writer 前也已停止旧消费者。
     */
    @After
    public void tearDown() throws Exception {
        try (Directory indexDirectory = directory;
             LuceneProductDocumentSearchService searchService = productDocumentSearchService;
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

    // ==================== 五表输入到 SKU 搜索：初始状态、关联更新、下架与删除 ====================

    /**
     * 单个连续场景覆盖五表关联、暂停消费、索引重开、价格库存、下架与源事务删除。
     * TODO:业务 Future 完成只表示源操作结束；Awaitility 检查目标最终结果，不要求 SQL 提交后立即可见。
     *   当前场景不校验任意故障下的全链路恢复，也不验证源事务在索引中的原子可见性。
     */
    @Test(timeout = 60000)
    public void testSynchronizeProductChanges() throws Exception {
        // 1. 源业务模型不包含目标文档；下面明确组装两个 SKU 和两个不同配送状态的仓库。
        MerchantEntity merchantEntity = new MerchantEntity(1L, "Acme store", true);
        CatalogProductEntity catalogProductEntity =
                new CatalogProductEntity(100L, "Nova phone", "Acme", "N1", "source only");
        ProductVariantEntity productVariantEntity1 =
                ProductVariantEntity.builder()
                        .id(1001L)
                        .productId(100L)
                        .merchantId(1L)
                        .merchantSku("A-BLACK")
                        .color("black")
                        .priceCent(129900L)
                        .onSale(true)
                        .build();
        ProductVariantEntity productVariantEntity2 =
                ProductVariantEntity.builder()
                        .id(1002L)
                        .productId(100L)
                        .merchantId(1L)
                        .merchantSku("A-WHITE")
                        .color("white")
                        .priceCent(149900L)
                        .onSale(true)
                        .build();
        ProductDocument productDocument1 =
                ProductDocument.builder()
                        .skuId(1001L)
                        .productId(100L)
                        .merchantId(1L)
                        .merchantName("Acme store")
                        .merchantSku("A-BLACK")
                        .title("Acme N1 Nova phone")
                        .brand("Acme")
                        .model("N1")
                        .color("black")
                        .priceCent(129900L)
                        .inStock(true)
                        .build();
        ProductDocument productDocument2 =
                ProductDocument.builder()
                        .skuId(1002L)
                        .productId(100L)
                        .merchantId(1L)
                        .merchantName("Acme store")
                        .merchantSku("A-WHITE")
                        .title("Acme N1 Nova phone")
                        .brand("Acme")
                        .model("N1")
                        .color("white")
                        .priceCent(149900L)
                        .inStock(false)
                        .build();

        ProductDocument updatedProductDocument1 =
                productDocument1.toBuilder()
                        .merchantName("Acme flagship")
                        .title("Acme N1 Nova pro")
                        .priceCent(119900L)
                        .inStock(false)
                        .build();
        ProductDocument updatedProductDocument2 =
                productDocument2.toBuilder()
                        .merchantName("Acme flagship")
                        .title("Acme N1 Nova pro")
                        .inStock(true)
                        .build();
        Set<ProductDocument> updatedProductDocumentSet =
                Set.of(updatedProductDocument1, updatedProductDocument2);

        // 2. 发布器贯穿用例；重开索引前先正常停止旧消费者，避免关闭仍在使用的 Writer。
        canalController.start();
        CanalRocketMQProducer canalRocketMQProducer = new CanalRocketMQProducer(producer, TOPIC);
        try (CanalMQStarter canalMQStarter =
                     new CanalMQStarter(
                             canalServer,
                             clientIdentity,
                             canalRocketMQProducer,
                             16,
                             Duration.ofMillis(10))) {
            AdapterProcessor adapterProcessor1 = new AdapterProcessor(List.of(productAdapter));
            try (PushConsumer pushConsumer1 =
                         new PushConsumerImpl(
                                 consumerClientManager,
                                 TOPIC,
                                 GROUP,
                                 adapterProcessor1,
                                 consumerConfig)) {
                pushConsumer1.start();
                canalMQStarter.start();
                Future<?> createFuture =
                        businessExecutor.submit(
                                () -> {
                                    mallService.createMerchant(merchantEntity);
                                    mallService.createWarehouse(
                                            new WarehouseEntity(10L, "local", true));
                                    mallService.createWarehouse(
                                            new WarehouseEntity(20L, "remote", false));
                                    // 第二个 SKU 的外键非法：先验证整个创建回滚，再用相同主键正常创建。
                                    ProductVariantEntity invalidProductVariantEntity =
                                            productVariantEntity2.toBuilder()
                                                    .merchantId(9999L)
                                                    .build();
                                    assertThrows(
                                            SQLException.class,
                                            () ->
                                                    mallService.createProduct(
                                                            catalogProductEntity,
                                                            List.of(
                                                                    productVariantEntity1,
                                                                    invalidProductVariantEntity)));
                                    mallService.createProduct(
                                            catalogProductEntity,
                                            List.of(productVariantEntity1, productVariantEntity2));
                                    mallService.createInventory(
                                            new InventoryEntity(1001L, 10L, 10, 2));
                                    mallService.createInventory(
                                            new InventoryEntity(1001L, 20L, 2, 2));
                                    mallService.createInventory(
                                            new InventoryEntity(1002L, 20L, 5, 1));
                                    return null;
                                });
                createFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                Set<ProductDocument> initialProductDocumentSet =
                        Set.of(productDocument1, productDocument2);
                await().atMost(WAIT)
                        .untilAsserted(
                                () -> {
                                    List<ProductDocument> productDocumentList =
                                            productDocumentSearchService.searchAll(10);
                                    assertEquals(2, productDocumentList.size());
                                    assertEquals(
                                            initialProductDocumentSet,
                                            new HashSet<>(productDocumentList));
                                    assertEquals(
                                            initialProductDocumentSet,
                                            new HashSet<>(
                                                    productDocumentSearchService.searchByTitleTerm(
                                                            "phone", 10)));
                                });

                // 3. 一次业务任务连续修改四类依赖和一个 SKU，最终输出应反映多表关联，而不是只处理 SKU 表。
                Future<?> updateFuture =
                        businessExecutor.submit(
                                () -> {
                                    mallService.updateMerchant(
                                            new MerchantEntity(1L, "Acme flagship", true));
                                    mallService.updateProduct(
                                            new CatalogProductEntity(
                                                    100L, "Nova pro", "Acme", "N1", "not indexed"));
                                    mallService.updateVariant(
                                            productVariantEntity1.toBuilder()
                                                    .priceCent(119900L)
                                                    .build());
                                    mallService.updateInventory(
                                            new InventoryEntity(1001L, 10L, 2, 2));
                                    mallService.updateWarehouse(
                                            new WarehouseEntity(20L, "remote", true));
                                    return null;
                                });
                updateFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                await().atMost(WAIT)
                        .untilAsserted(
                                () -> {
                                    List<ProductDocument> productDocumentList =
                                            productDocumentSearchService.searchAll(10);
                                    assertEquals(2, productDocumentList.size());
                                    assertEquals(
                                            updatedProductDocumentSet,
                                            new HashSet<>(productDocumentList));
                                    assertTrue(
                                            productDocumentSearchService
                                                    .searchByTitleTerm("phone", 10)
                                                    .isEmpty());
                                    assertEquals(
                                            updatedProductDocumentSet,
                                            new HashSet<>(
                                                    productDocumentSearchService.searchByTitleTerm(
                                                            "pro", 10)));
                                    assertEquals(
                                            List.of(updatedProductDocument1),
                                            productDocumentSearchService.searchByPriceRange(
                                                    100000L, 120000L, 10));
                                });
            }

            // 4. 旧消费者已停止；重开相同索引，后续只发送变化事件，不重新发送全量关联行。
            productDocumentSearchService.close();
            productDocumentSearchService = new LuceneProductDocumentSearchService(directory);
            List<ProductDocument> reopenedProductDocumentList =
                    productDocumentSearchService.searchAll(10);
            assertEquals(2, reopenedProductDocumentList.size());
            assertEquals(updatedProductDocumentSet, new HashSet<>(reopenedProductDocumentList));

            Future<?> reopenFuture =
                    businessExecutor.submit(
                            () -> {
                                mallService.updateMerchant(
                                        new MerchantEntity(1L, "Acme reopened", true));
                                // 相同商家行再次更新，不应新增同主键的商品文档；仍使用真实 SQL 触发变化。
                                mallService.updateMerchant(
                                        new MerchantEntity(1L, "Acme reopened", true));
                                mallService.updateInventory(new InventoryEntity(1001L, 10L, 5, 2));
                                return null;
                            });
            reopenFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            // 源库已提交但消费者还没启动；查询仍应看到 Lucene 旧提交，不能回查 DAO 提前读新值。
            List<ProductDocument> delayedProductDocumentList =
                    productDocumentSearchService.searchAll(10);
            assertEquals(2, delayedProductDocumentList.size());
            assertEquals(updatedProductDocumentSet, new HashSet<>(delayedProductDocumentList));

            productAdapter = new ProductAdapter(DATABASE, productDocumentSearchService);
            AdapterProcessor adapterProcessor2 = new AdapterProcessor(List.of(productAdapter));
            try (PushConsumer pushConsumer2 =
                         new PushConsumerImpl(
                                 consumerClientManager,
                                 TOPIC,
                                 GROUP,
                                 adapterProcessor2,
                                 consumerConfig)) {
                pushConsumer2.start();
                ProductDocument reopenedProductDocument1 =
                        updatedProductDocument1.toBuilder()
                                .merchantName("Acme reopened")
                                .inStock(true)
                                .build();
                ProductDocument reopenedProductDocument2 =
                        updatedProductDocument2.toBuilder().merchantName("Acme reopened").build();
                Set<ProductDocument> reopenedProductDocumentSet =
                        Set.of(reopenedProductDocument1, reopenedProductDocument2);
                await().atMost(WAIT)
                        .untilAsserted(
                                () -> {
                                    List<ProductDocument> productDocumentList =
                                            productDocumentSearchService.searchAll(10);
                                    assertEquals(2, productDocumentList.size());
                                    assertEquals(
                                            reopenedProductDocumentSet,
                                            new HashSet<>(productDocumentList));
                                    assertEquals(
                                            reopenedProductDocumentSet,
                                            new HashSet<>(
                                                    productDocumentSearchService.searchByTitleTerm(
                                                            "pro", 10)));
                                    assertEquals(
                                            List.of(reopenedProductDocument1),
                                            productDocumentSearchService.searchByPriceRange(
                                                    100000L, 120000L, 10));
                                });
                // 5. 下架保留源行；删除则由源事务先删库存再删 SKU，两者最终都使目标文档消失。
                Future<?> deleteFuture =
                        businessExecutor.submit(
                                () -> {
                                    mallService.updateVariant(
                                            productVariantEntity1.toBuilder()
                                                    .priceCent(119900L)
                                                    .onSale(false)
                                                    .build());
                                    mallService.deleteVariant(1002L);
                                    return null;
                                });
                deleteFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                await().atMost(WAIT)
                        .untilAsserted(
                                () -> {
                                    assertTrue(
                                            productDocumentSearchService.searchAll(10).isEmpty());
                                    assertTrue(
                                            productDocumentSearchService
                                                    .searchByTitleTerm("pro", 10)
                                                    .isEmpty());
                                });
            }
        }
    }
}
