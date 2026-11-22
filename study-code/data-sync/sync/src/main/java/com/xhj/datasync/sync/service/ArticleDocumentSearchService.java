package com.xhj.datasync.sync.service;

import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.datasync.model.document.ArticleDocument;

import java.io.IOException;
import java.util.List;

/**
 * ArticleDocumentSearchService
 *
 * @author XJks
 * @description 本例的搜索端口。适配器通过事件入口调用目标实现，不依赖 Lucene 的 Document、Writer 或 Reader。
 * TODO:save/delete 是待提交的索引修改；commit 成功后，新打开的查询 Reader 才能看到本次修改。
 *   这是本例选择的持久化提交与查询方式，不是所有搜索引擎都具有的统一事务接口。
 */
public interface ArticleDocumentSearchService {
    /**
     * 应用当前行事件并提交目标，成功返回后调用方才可报告本次目标处理成功。
     * 当前事件提交与源事务、MQ 消费确认相互独立。
     */
    void apply(Dml dml) throws IOException;

    /**
     * 按业务主键替换文档；相同事件重复处理不会新增同主键的可见文档，不负责拒绝过期事件。
     */
    void save(ArticleDocument articleDocument) throws IOException;

    /**
     * 按业务主键删除文档；目标不存在时也成功。
     */
    void delete(long articleId) throws IOException;

    /**
     * 清空索引，只供暂停业务写入和增量消费后的离线重建使用。
     */
    void deleteAll() throws IOException;

    /**
     * 提交索引修改；失败必须向消费调用方传播。
     */
    void commit() throws IOException;

    /**
     * 搜索已规范化的单个标题词项，不是解析任意搜索表达式。
     */
    List<ArticleDocument> searchByTitleTerm(String titleTerm, int limit) throws IOException;

    /**
     * 查询已提交的全部可见文档，最多返回 limit 条，不保证业务主键顺序。
     */
    List<ArticleDocument> searchAll(int limit) throws IOException;
}
