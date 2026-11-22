package com.xhj.datasync.sync.lucene;

import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.datasync.model.document.ArticleDocument;
import com.xhj.datasync.sync.service.ArticleDocumentSearchService;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.Directory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * LuceneArticleDocumentSearchService
 *
 * @author XJks
 * @description 将文章搜索端口映射到真实 Lucene API；不实现采集、MQ 或数据库业务。
 * TODO:业务主键通过 StringField 保存，标题通过 TextField 和 StandardAnalyzer 建索引。
 *   save/delete 修改 IndexWriter，commit 发布持久化提交；每次查询新开 DirectoryReader 读取已提交视图。
 *   文章实现不用 NRT Reader；已打开的 Reader 不会因后续 commit 自动改变。
 * @see IndexWriter#updateDocument(Term, Iterable)
 * @see DirectoryReader#open(Directory)
 */
public class LuceneArticleDocumentSearchService
        implements ArticleDocumentSearchService, AutoCloseable {
    /**
     * 精确匹配业务主键，不分词；也存储以还原查询结果。
     */
    private static final String ARTICLE_ID = "article_id";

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
    public LuceneArticleDocumentSearchService(Directory directory) throws IOException {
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

    // ==================== 事件应用：转换本条行数据并提交 ====================

    /**
     * 直接使用当前事件的文章行更新索引，不回查源数据库。
     * TODO:{@link #save(ArticleDocument)} 或 {@link #delete(long)} 后执行 {@link #commit()}，完成本次目标更新。
     *   业务 SQL 提交到本方法完成之间存在同步延迟；源事件有效有序并最终处理成功后，文章搜索状态逐步收敛。
     *   本次提交不包含源事务或 MQ 消费确认，也不负责拒绝过期事件。
     *
     * @see ArticleDocumentSearchService#apply(Dml)
     */
    @Override
    public void apply(Dml dml) throws IOException {
        // 1. 根据事件中的完整行决定文档是否存在。
        for (Map<String, Object> rowMap : dml.getData()) {
            long articleId = ((Number) rowMap.get("id")).longValue();
            if ("DELETE".equals(dml.getType())) {
                delete(articleId);
                continue;
            }
            boolean published = (Boolean) rowMap.get("published");
            if (published) {
                String title = (String) rowMap.get("title");
                ArticleDocument articleDocument = new ArticleDocument(articleId, title);
                save(articleDocument);
            } else {
                delete(articleId);
            }
        }

        // 2. 成功提交后才允许适配器向 SDK 返回成功。
        commit();
    }

    // ==================== 写入：以业务主键替换或删除 ====================

    /**
     * 同主键重复处理只保留一份可见文档。updateDocument 是按 Term 删除旧匹配再添加新文档，非 SQL 更新。
     * 重复写入不会增加可见文档数量，但过期事件仍可能覆盖新值；事件顺序由上游 FIFO 链路负责。
     *
     * @see IndexWriter#updateDocument(Term, Iterable)
     */
    @Override
    public void save(ArticleDocument articleDocument) throws IOException {
        // 1. 将应用文档转换为 Lucene 字段，不把 Lucene 类型暴露给上层应用。
        String articleId = Long.toString(articleDocument.getId());
        Document document = new Document();
        document.add(new StringField(ARTICLE_ID, articleId, Field.Store.YES));
        document.add(new TextField(TITLE, articleDocument.getTitle(), Field.Store.YES));

        // 2. 使用业务主键 Term，不使用查询结果中的内部 docID 充当业务标识。
        Term term = new Term(ARTICLE_ID, articleId);
        indexWriter.updateDocument(term, document);
    }

    /**
     * 按业务主键删除；重复删除无须区分目标是否存在。
     */
    @Override
    public void delete(long articleId) throws IOException {
        Term term = new Term(ARTICLE_ID, Long.toString(articleId));
        indexWriter.deleteDocuments(term);
    }

    /**
     * 离线重建使用，调用方先暂停业务写入与增量消费。
     */
    @Override
    public void deleteAll() throws IOException {
        indexWriter.deleteAll();
    }

    /**
     * 将 Writer 中待提交的修改落为新提交，不负责 MQ 确认。
     */
    @Override
    public void commit() throws IOException {
        indexWriter.commit();
    }

    // ==================== 查询：每次打开已提交视图 ====================

    /**
     * titleTerm 需已分词并规范化，如 lucene；本方法不会替调用方分析整句查询。
     */
    @Override
    public List<ArticleDocument> searchByTitleTerm(String titleTerm, int limit) throws IOException {
        Term term = new Term(TITLE, titleTerm);
        Query query = new TermQuery(term);
        return search(query, limit);
    }

    /**
     * 查询所有可见文档，但不承诺返回业务主键顺序。
     */
    @Override
    public List<ArticleDocument> searchAll(int limit) throws IOException {
        Query query = new MatchAllDocsQuery();
        return search(query, limit);
    }

    // ==================== 内部查询：读取已提交的文章结果 ====================

    /**
     * 一个查询独占一个 Reader；读存储字段必须仍使用同一 Reader 中的 docID。
     *
     * @see DirectoryReader#open(Directory)
     * @see IndexSearcher#storedFields()
     */
    private List<ArticleDocument> search(Query query, int limit) throws IOException {
        // 1. 新开 Reader 只看最近一次成功 commit，不等待后台消费线程。
        try (DirectoryReader directoryReader = DirectoryReader.open(directory)) {
            IndexSearcher indexSearcher = new IndexSearcher(directoryReader);
            TopDocs topDocs = indexSearcher.search(query, limit);

            // 2. 分数命中只带 docID；通过存储字段还原应用文档后关闭 Reader。
            List<ArticleDocument> articleDocumentList = new ArrayList<>();
            for (ScoreDoc scoreDoc : topDocs.scoreDocs) {
                Document document = indexSearcher.storedFields().document(scoreDoc.doc);
                ArticleDocument articleDocument =
                        new ArticleDocument(
                                Long.parseLong(document.get(ARTICLE_ID)), document.get(TITLE));
                articleDocumentList.add(articleDocument);
            }
            return articleDocumentList;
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
