package com.xhj.datasync.model.document;

import lombok.Value;

/**
 * ArticleDocument
 *
 * @author XJks
 * @description 搜索目标所需的文章数据，由变化事件或离线读取结果组装，不携带数据库或 Lucene 对象。
 */
@Value
public class ArticleDocument {
    /**
     * 文章业务主键，不是 Lucene 内部 docID。
     */
    long id;

    /**
     * 搜索与结果展示所需的标题。
     */
    String title;
}
