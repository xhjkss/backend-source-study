package com.xhj.datasync.sync.adapter;

import com.xhj.canal.adapter.launcher.loader.AdapterProcessor;
import com.xhj.canal.client.adapter.OuterAdapter;
import com.xhj.canal.client.adapter.support.Dml;
import com.xhj.datasync.sync.service.ArticleDocumentSearchService;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.List;

/**
 * ArticleAdapter
 *
 * @author XJks
 * @description 筛选本业务的源事件，由搜索接口的 Lucene 实现完成数据转换和索引提交。
 * TODO:SDK → {@link AdapterProcessor#consume} → {@link AdapterProcessor#writeOut(List)}
 *   → {@link #sync(List)} → {@link ArticleDocumentSearchService#apply(Dml)}。
 *   apply 成功返回表示当前事件的目标提交成功；AdapterProcessor 正常返回后，SDK 才继续消费确认。
 *   源事务可能包含其他尚未应用的事件，本次提交不表示源库与索引已在同一事务中生效。
 */
@Slf4j
public class ArticleAdapter implements OuterAdapter {
    /**
     * 对应 Dml.database 的源 schema。
     */
    private final String database;

    /**
     * 匹配的源表。
     */
    private final String table;

    /**
     * 本业务真实目标操作入口，与另一案例具有相同职责。
     */
    private final ArticleDocumentSearchService articleDocumentSearchService;

    /**
     * 注入源匹配条件与目标，不在构造时启动线程。
     */
    public ArticleAdapter(
            String database,
            String table,
            ArticleDocumentSearchService articleDocumentSearchService) {
        this.database = database;
        this.table = table;
        this.articleDocumentSearchService = articleDocumentSearchService;
    }

    // ==================== 事件接收：筛选来源、应用索引、报告结果 ====================

    /**
     * 同一输入阶段只承担来源筛选与异常边界；具体数据映射和存储由 Lucene 实现负责。
     *
     * @see OuterAdapter#sync(List)
     */
    @Override
    public void sync(List<Dml> dmlList) {
        for (Dml dml : dmlList) {
            // 1. 过滤其他库表的事件。
            if (!(database.equals(dml.getDatabase()) && table.equals(dml.getTable()))) {
                continue;
            }

            // 2. 真实索引实现应用变化并提交；失败继续交给已有 SDK 处理。
            try {
                articleDocumentSearchService.apply(dml);
                log.info(
                        "索引事件已应用 database={} table={} type={}",
                        dml.getDatabase(),
                        dml.getTable(),
                        dml.getType());
            } catch (IOException exception) {
                throw new IllegalStateException("同步索引失败 table=" + dml.getTable(), exception);
            }
        }
    }
}
