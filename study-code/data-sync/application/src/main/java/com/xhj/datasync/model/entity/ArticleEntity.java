package com.xhj.datasync.model.entity;

import lombok.Value;

/**
 * ArticleEntity
 *
 * @author XJks
 * @description 数据库中的文章当前状态；不是变化事件，也不是 Lucene 文档。
 */
@Value
public class ArticleEntity {
    /**
     * 业务主键，同时作为搜索文档的稳定标识。
     */
    long id;

    /**
     * 文章标题，交给搜索实现分词。
     */
    String title;

    /**
     * 是否发布；未发布的文章仍在数据库，但不应出现在搜索结果中。
     */
    boolean published;
}
