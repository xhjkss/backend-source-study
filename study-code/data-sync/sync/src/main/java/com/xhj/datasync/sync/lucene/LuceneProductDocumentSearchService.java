package com.xhj.datasync.sync.lucene;

import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.datasync.model.document.ProductDocument;
import com.xhj.datasync.sync.service.ProductDocumentSearchService;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.Directory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * LuceneProductDocumentSearchService
 *
 * @author XJks
 * @description 将商品搜索端口映射到真实 Lucene API；不实现采集、MQ 或数据库业务。
 * TODO:业务主键通过 StringField 保存，标题通过 TextField 和 StandardAnalyzer 建索引。
 *   save/delete 修改 IndexWriter，commit 发布持久化提交；每次查询新开 DirectoryReader 读取已提交视图。
 *   外部查询只读已提交 Reader；应用商品事件时，用 Writer NRT Reader 关联本次刚写入的行。
 * TODO:目标需要的关联行与最终 SKU 文档都由同一个 IndexWriter 持久化，不在另一个 Map 中模拟关系存储。
 *   document_type 区分两类文档；业务查询必须限定 product_document，不能把源行当成商品返回。
 * @see IndexWriter#updateDocument(Term, Iterable)
 * @see DirectoryReader#open(Directory)
 */
public class LuceneProductDocumentSearchService
        implements ProductDocumentSearchService, AutoCloseable {
    /**
     * 区分五类关联行与最终商品文档的索引字段。
     */
    private static final String DOCUMENT_TYPE = "document_type";

    /**
     * 关联行逻辑键，格式为 table:主键值；最终商品仍用 sku_id 主键。
     */
    private static final String DOCUMENT_KEY = "document_key";

    /**
     * 关联行字段独立命名，避免与最终文档的同名字段具有不同 Lucene 类型。
     * TODO:document_type 只是过滤条件，不是独立 schema；同索引内不能让 sku_id 同时变成文本主键和数值 Point。
     *   row.sku_id 与最终 sku_id 分开命名，前者用于关联查询，后者用于业务结果。
     */
    private static final String ROW_FIELD_PREFIX = "row.";

    /**
     * 业务查询只返回此类型。
     */
    private static final String PRODUCT_DOCUMENT = "product_document";

    /**
     * 关联查询需要精确查找的外键列，建立 LongPoint，不仅保存字段。
     */
    private static final Set<String> REFERENCE_FIELD_SET =
            Set.of("product_id", "merchant_id", "sku_id", "warehouse_id");

    /**
     * 按布尔类型写入，缺失/错误类型不能静默变成停用或下架。
     */
    private static final Set<String> BOOLEAN_FIELD_SET =
            Set.of("enabled", "on_sale", "serviceable");

    /**
     * 精确匹配业务主键，不分词；也存储以还原查询结果。
     */
    private static final String SKU_ID = "sku_id";

    /**
     * 标题字段名，分词并存储原始字符串。
     */
    private static final String TITLE = "title";

    /**
     * 外部持有目录所有权；本类 close 不关闭 Directory。
     */
    private final Directory directory;

    /**
     * 本类持有并关闭的标题分析器。
     */
    private final StandardAnalyzer standardAnalyzer;

    /**
     * 所有保存、删除、提交都使用这一个线程安全 Writer。
     */
    private final IndexWriter indexWriter;

    /**
     * 打开 Writer；第一次查询前需要显式 commit 创建可读的初始提交。
     */
    public LuceneProductDocumentSearchService(Directory directory) throws IOException {
        this.directory = directory;
        standardAnalyzer = new StandardAnalyzer();
        IndexWriterConfig indexWriterConfig = new IndexWriterConfig(standardAnalyzer);
        try {
            indexWriter = new IndexWriter(directory, indexWriterConfig);
        } catch (IOException exception) {
            standardAnalyzer.close();
            throw exception;
        }
    }

    // ==================== 事件应用：保存关联行、重建受影响文档、统一提交 ====================

    /**
     * 监视器保护本实例的“行写入→NRT 关联→商品更新→commit”，防止不同表事件交错覆盖同一 SKU。
     * TODO:关联行通过同一 IndexWriter 写入 Lucene；本次事件与此前已应用事件共同构成关联计算的数据。
     *   Writer NRT Reader 能看到本次未提交行，外部 Directory Reader 仍只看已提交状态。
     *   成功提交包含关联行和生成的 SKU 文档；失败不报告成功，SDK 重试会再次按逻辑键应用。
     * TODO:其他表在源库已经修改、但其 Dml 尚未应用时，这里只读 Lucene 中已应用事件形成的旧行。
     *   本次 NRT 视图包含当前事件刚写入的行，不包含尚未处理的源变化；不回查 DAO 越过事件。
     *   相关表 Dml 之后到达时，再查询受影响 SKU 并按新的索引状态重建。
     * TODO:监视器只保证本实例的一次关联更新完整执行，不负责排列不同表事件的源事务顺序。
     *   {@link #collectAffectedSkuIds} 列出本事件影响的 SKU；{@link #commit()} 后新开的目录 Reader 可见本次结果。
     *   各源记录的事件顺序有效且所有相关事件最终成功时，目标逐步收敛；旧事件覆盖、消息遗漏及永久失败不由本锁解决。
     *
     * @see DirectoryReader#open(IndexWriter)
     * @see ProductDocumentSearchService#apply(Dml)
     */
    @Override
    public synchronized void apply(Dml dml) throws IOException {
        // 1. 每个源表事件只替换/删除自身的关联行文档，联合主键由 pkNames 有序拼接。
        for (Map<String, Object> rowMap : dml.getData()) {
            writeSourceRow(dml, rowMap);
        }

        // 2. 用同一个 NRT 视图查关联与受影响 SKU；不把全表加载为一套长驻 Map。
        try (DirectoryReader directoryReader = DirectoryReader.open(indexWriter)) {
            IndexSearcher indexSearcher = new IndexSearcher(directoryReader);
            Set<Long> skuIdSet = new LinkedHashSet<>();
            for (Map<String, Object> rowMap : dml.getData()) {
                collectAffectedSkuIds(indexSearcher, dml.getTable(), rowMap, skuIdSet);
            }

            // 3. 从 Lucene 关联行生成最终 SKU 文档，文档类型与逻辑键和关联行隔离。
            for (long skuId : skuIdSet) {
                ProductDocument productDocument = loadProductDocument(indexSearcher, skuId);
                if (productDocument == null) delete(skuId);
                else save(productDocument);
            }
        }

        // 4. 无受影响 SKU 时也提交关联行，之后的 SKU 事件或服务重建仍能从索引读取它。
        commit();
    }

    // ==================== 写入：以业务主键替换或删除 ====================

    /**
     * 同主键重复处理只保留一份可见文档。updateDocument 是按 Term 删除旧匹配再添加新文档，非 SQL 更新。
     * 重复写入不会增加可见文档数量，但过期事件仍可能覆盖新值；正常 FIFO 保持同一源记录的顺序，不提供跨表全局顺序。
     *
     * @see IndexWriter#updateDocument(Term, Iterable)
     */
    @Override
    public synchronized void save(ProductDocument productDocument) throws IOException {
        // 1. 将应用文档转换为 Lucene 字段，不把 Lucene 类型暴露给上层应用。
        String skuId = Long.toString(productDocument.getSkuId());
        Document document = new Document();
        document.add(new StringField(DOCUMENT_TYPE, PRODUCT_DOCUMENT, Field.Store.NO));
        document.add(new StringField(SKU_ID, skuId, Field.Store.YES));
        document.add(new TextField(TITLE, productDocument.getTitle(), Field.Store.YES));
        document.add(new StoredField("product_id", productDocument.getProductId()));
        document.add(new StoredField("merchant_id", productDocument.getMerchantId()));
        document.add(new StoredField("merchant_name", productDocument.getMerchantName()));
        document.add(new StoredField("merchant_sku", productDocument.getMerchantSku()));
        document.add(new StoredField("brand", productDocument.getBrand()));
        document.add(new StoredField("model", productDocument.getModel()));
        document.add(new StoredField("color", productDocument.getColor()));
        document.add(new LongPoint("price_cent", productDocument.getPriceCent()));
        document.add(new StoredField("price_cent", productDocument.getPriceCent()));
        document.add(new StoredField("in_stock", Boolean.toString(productDocument.isInStock())));

        // 2. 使用业务主键 Term，不使用查询结果中的内部 docID 充当业务标识。
        Term term = new Term(SKU_ID, skuId);
        indexWriter.updateDocument(term, document);
    }

    /**
     * 按业务主键删除；重复删除无须区分目标是否存在。
     */
    @Override
    public synchronized void delete(long skuId) throws IOException {
        Term term = new Term(SKU_ID, Long.toString(skuId));
        indexWriter.deleteDocuments(term);
    }

    /**
     * 将 Writer 中待提交的修改落为新提交，不负责 MQ 确认。
     */
    @Override
    public synchronized void commit() throws IOException {
        indexWriter.commit();
    }

    // ==================== 查询：每次打开已提交视图 ====================

    /**
     * titleTerm 需已分词并规范化，如 lucene；本方法不会替调用方分析整句查询。
     */
    @Override
    public List<ProductDocument> searchByTitleTerm(String titleTerm, int limit) throws IOException {
        Term term = new Term(TITLE, titleTerm);
        Query query = new TermQuery(term);
        return search(query, limit);
    }

    /**
     * 按金额分值做闭区间查询，使用 LongPoint 而非对字符串价格做字典序比较。
     */
    @Override
    public List<ProductDocument> searchByPriceRange(
            long minimumPriceCent, long maximumPriceCent, int limit) throws IOException {
        Query query = LongPoint.newRangeQuery("price_cent", minimumPriceCent, maximumPriceCent);
        return search(query, limit);
    }

    /**
     * 查询所有可见文档，但不承诺返回业务主键顺序。
     */
    @Override
    public List<ProductDocument> searchAll(int limit) throws IOException {
        Query query = new MatchAllDocsQuery();
        return search(query, limit);
    }

    // ==================== 内部关联索引：真实 Lucene 字段、主键与查询 ====================

    /**
     * 以源表和 Dml 主键生成稳定文档键，库存联合主键示例为 inventory:1001:10。
     */
    private void writeSourceRow(Dml dml, Map<String, Object> rowMap) throws IOException {
        StringBuilder documentKeyStringBuilder = new StringBuilder(dml.getTable());
        for (String pkName : dml.getPkNames()) {
            long key = ((Number) rowMap.get(pkName)).longValue();
            documentKeyStringBuilder.append(':').append(key);
        }
        Term keyTerm = new Term(DOCUMENT_KEY, documentKeyStringBuilder.toString());
        if ("DELETE".equals(dml.getType())) {
            indexWriter.deleteDocuments(keyTerm);
            return;
        }

        Document document = new Document();
        document.add(new StringField(DOCUMENT_TYPE, dml.getTable(), Field.Store.NO));
        document.add(
                new StringField(DOCUMENT_KEY, documentKeyStringBuilder.toString(), Field.Store.NO));
        // 只保存关联和组装所需列，不把内部备注或无关源字段搬进目标索引。
        List<String> fieldNameList =
                switch (dml.getTable()) {
                    case "merchant" -> List.of("id", "name", "enabled");
                    case "catalog_product" -> List.of("id", "name", "brand", "model");
                    case "product_variant" -> List.of(
                            "id",
                            "product_id",
                            "merchant_id",
                            "merchant_sku",
                            "color",
                            "price_cent",
                            "on_sale");
                    case "warehouse" -> List.of("id", "serviceable");
                    case "inventory" -> List.of("sku_id", "warehouse_id", "on_hand", "reserved");
                    default -> throw new IllegalArgumentException("不是商城源表: " + dml.getTable());
                };
        for (String fieldName : fieldNameList) {
            Object value = Objects.requireNonNull(rowMap.get(fieldName), fieldName);
            String storedFieldName = ROW_FIELD_PREFIX + fieldName;
            if (BOOLEAN_FIELD_SET.contains(fieldName)) {
                boolean booleanValue = (Boolean) value;
                document.add(new StoredField(storedFieldName, Boolean.toString(booleanValue)));
            } else if (value instanceof Number number) {
                document.add(new StoredField(storedFieldName, number.longValue()));
                if (REFERENCE_FIELD_SET.contains(fieldName)) {
                    document.add(new LongPoint(storedFieldName, number.longValue()));
                }
            } else if (value instanceof String text) {
                document.add(new StoredField(storedFieldName, text));
            } else {
                throw new IllegalArgumentException("不支持的商城行字段: " + fieldName);
            }
        }
        indexWriter.updateDocument(keyTerm, document);
    }

    /**
     * 商家/款式影响其 SKU，仓库影响其库存所属 SKU；删除也用事件主键继续列出影响范围。
     */
    private void collectAffectedSkuIds(
            IndexSearcher indexSearcher,
            String table,
            Map<String, Object> rowMap,
            Set<Long> skuIdSet)
            throws IOException {
        List<Document> rowDocumentList;
        switch (table) {
            case "merchant" -> rowDocumentList =
                    findSourceRows(
                            indexSearcher,
                            "product_variant",
                            "merchant_id",
                            ((Number) rowMap.get("id")).longValue());
            case "catalog_product" -> rowDocumentList =
                    findSourceRows(
                            indexSearcher,
                            "product_variant",
                            "product_id",
                            ((Number) rowMap.get("id")).longValue());
            case "warehouse" -> rowDocumentList =
                    findSourceRows(
                            indexSearcher,
                            "inventory",
                            "warehouse_id",
                            ((Number) rowMap.get("id")).longValue());
            case "product_variant" -> {
                skuIdSet.add(((Number) rowMap.get("id")).longValue());
                return;
            }
            case "inventory" -> {
                skuIdSet.add(((Number) rowMap.get("sku_id")).longValue());
                return;
            }
            default -> throw new IllegalArgumentException("不是商城源表: " + table);
        }
        String idField = "warehouse".equals(table) ? "sku_id" : "id";
        for (Document document : rowDocumentList) {
            skuIdSet.add(readLong(document, idField));
        }
    }

    /**
     * 按 table:id 精确读一条关联行；主键业务值不是 Lucene 内部 docID。
     */
    private Document findSourceRow(IndexSearcher indexSearcher, String table, long id)
            throws IOException {
        Query query = new TermQuery(new Term(DOCUMENT_KEY, table + ":" + id));
        TopDocs topDocs = indexSearcher.search(query, 1);
        if (topDocs.scoreDocs.length == 0) return null;
        ScoreDoc scoreDoc = topDocs.scoreDocs[0];
        return indexSearcher.storedFields().document(scoreDoc.doc);
    }

    /**
     * 按文档类型和数值外键查关联行；小规模案例返回全部匹配行，不额外创建关系缓存。
     */
    private List<Document> findSourceRows(
            IndexSearcher indexSearcher, String table, String referenceField, long referenceId)
            throws IOException {
        BooleanQuery.Builder queryBuilder = new BooleanQuery.Builder();
        queryBuilder.add(new TermQuery(new Term(DOCUMENT_TYPE, table)), BooleanClause.Occur.FILTER);
        queryBuilder.add(
                LongPoint.newExactQuery(ROW_FIELD_PREFIX + referenceField, referenceId),
                BooleanClause.Occur.FILTER);
        Query query = queryBuilder.build();
        int limit = Math.max(1, indexSearcher.getIndexReader().numDocs());
        TopDocs topDocs = indexSearcher.search(query, limit);
        List<Document> rowDocumentList = new ArrayList<>();
        for (ScoreDoc scoreDoc : topDocs.scoreDocs) {
            rowDocumentList.add(indexSearcher.storedFields().document(scoreDoc.doc));
        }
        return rowDocumentList;
    }

    /**
     * 同一 NRT 视图中的关联行组装 SKU；缺失依赖先不输出，后续事件再重建。
     */
    private ProductDocument loadProductDocument(IndexSearcher indexSearcher, long skuId)
            throws IOException {
        Document variantRowDocument = findSourceRow(indexSearcher, "product_variant", skuId);
        if (variantRowDocument == null || !readBoolean(variantRowDocument, "on_sale")) return null;
        long productId = readLong(variantRowDocument, "product_id");
        long merchantId = readLong(variantRowDocument, "merchant_id");
        Document productRowDocument = findSourceRow(indexSearcher, "catalog_product", productId);
        Document merchantRowDocument = findSourceRow(indexSearcher, "merchant", merchantId);
        if (productRowDocument == null
                || merchantRowDocument == null
                || !readBoolean(merchantRowDocument, "enabled")) {
            return null;
        }
        boolean inStock = false;
        List<Document> inventoryDocumentList =
                findSourceRows(indexSearcher, "inventory", "sku_id", skuId);
        for (Document inventoryRowDocument : inventoryDocumentList) {
            Document warehouseRowDocument =
                    findSourceRow(
                            indexSearcher,
                            "warehouse",
                            readLong(inventoryRowDocument, "warehouse_id"));
            if (warehouseRowDocument != null
                    && readBoolean(warehouseRowDocument, "serviceable")
                    && readLong(inventoryRowDocument, "on_hand")
                    > readLong(inventoryRowDocument, "reserved")) {
                inStock = true;
                break;
            }
        }
        String brand = productRowDocument.get(ROW_FIELD_PREFIX + "brand");
        String model = productRowDocument.get(ROW_FIELD_PREFIX + "model");
        String title =
                brand + " " + model + " " + productRowDocument.get(ROW_FIELD_PREFIX + "name");
        long priceCent = readLong(variantRowDocument, "price_cent");
        return ProductDocument.builder()
                .skuId(skuId)
                .productId(productId)
                .merchantId(merchantId)
                .merchantName(merchantRowDocument.get(ROW_FIELD_PREFIX + "name"))
                .merchantSku(variantRowDocument.get(ROW_FIELD_PREFIX + "merchant_sku"))
                .title(title)
                .brand(brand)
                .model(model)
                .color(variantRowDocument.get(ROW_FIELD_PREFIX + "color"))
                .priceCent(priceCent)
                .inStock(inStock)
                .build();
    }

    /**
     * 关联行必须存在相应状态字段，缺失不能悄悄解释成停用或下架。
     */
    private boolean readBoolean(Document document, String fieldName) {
        String value =
                Objects.requireNonNull(document.get(ROW_FIELD_PREFIX + fieldName), fieldName);
        return Boolean.parseBoolean(value);
    }

    /**
     * 读取 StoredField 的数字原值，不经过字符串价格/编号比较。
     */
    private long readLong(Document document, String fieldName) {
        Number number = document.getField(ROW_FIELD_PREFIX + fieldName).numericValue();
        return number.longValue();
    }

    // ==================== 内部查询：读取已提交的商品结果 ====================

    /**
     * 一个查询独占一个 Reader；读存储字段必须仍使用同一 Reader 中的 docID。
     *
     * @see DirectoryReader#open(Directory)
     * @see IndexSearcher#storedFields()
     */
    private List<ProductDocument> search(Query query, int limit) throws IOException {
        // 1. 新开 Reader 只看最近一次成功 commit，不等待后台消费线程。
        try (DirectoryReader directoryReader = DirectoryReader.open(directory)) {
            IndexSearcher indexSearcher = new IndexSearcher(directoryReader);
            BooleanQuery.Builder queryBuilder = new BooleanQuery.Builder();
            queryBuilder.add(
                    new TermQuery(new Term(DOCUMENT_TYPE, PRODUCT_DOCUMENT)),
                    BooleanClause.Occur.FILTER);
            queryBuilder.add(query, BooleanClause.Occur.MUST);
            Query productQuery = queryBuilder.build();
            TopDocs topDocs = indexSearcher.search(productQuery, limit);

            // 2. 分数命中只带 docID；通过存储字段还原应用文档后关闭 Reader。
            List<ProductDocument> productDocumentList = new ArrayList<>();
            for (ScoreDoc scoreDoc : topDocs.scoreDocs) {
                Document document = indexSearcher.storedFields().document(scoreDoc.doc);
                Number productIdNumber = document.getField("product_id").numericValue();
                Number merchantIdNumber = document.getField("merchant_id").numericValue();
                Number priceCentNumber = document.getField("price_cent").numericValue();
                ProductDocument productDocument =
                        ProductDocument.builder()
                                .skuId(Long.parseLong(document.get(SKU_ID)))
                                .productId(productIdNumber.longValue())
                                .merchantId(merchantIdNumber.longValue())
                                .merchantName(document.get("merchant_name"))
                                .merchantSku(document.get("merchant_sku"))
                                .title(document.get(TITLE))
                                .brand(document.get("brand"))
                                .model(document.get("model"))
                                .color(document.get("color"))
                                .priceCent(priceCentNumber.longValue())
                                .inStock(Boolean.parseBoolean(document.get("in_stock")))
                                .build();
                productDocumentList.add(productDocument);
            }
            return productDocumentList;
        }
    }

    // ==================== 资源：Reader 随查询关闭，Writer 在目录之前关闭 ====================

    /**
     * 先关闭 Writer，再关闭分析器；Directory 仍由外部环境关闭。
     */
    @Override
    public void close() throws IOException {
        try {
            indexWriter.close();
        } finally {
            standardAnalyzer.close();
        }
    }
}
