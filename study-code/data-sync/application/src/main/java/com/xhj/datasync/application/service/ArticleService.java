package com.xhj.datasync.application.service;

import com.xhj.datasync.application.dao.ArticleDao;
import com.xhj.datasync.model.entity.ArticleEntity;

import java.sql.SQLException;
import java.util.List;

/**
 * ArticleService
 *
 * @author XJks
 * @description 文章业务入口。新增、修改、下架都只修改源数据库；Canal 负责发现变化并发送 MQ。
 */
public class ArticleService {
    /**
     * 数据库访问依赖，不持有 Producer。
     */
    private final ArticleDao articleDao;

    /**
     * 由应用组装数据库依赖。
     */
    public ArticleService(ArticleDao articleDao) {
        this.articleDao = articleDao;
    }

    /**
     * 创建已发布文章或草稿。
     */
    public void create(ArticleEntity articleEntity) throws SQLException {
        articleDao.insert(articleEntity);
    }

    /**
     * 修改标题或发布状态；不能把对不存在文章的更新当作成功。
     */
    public void update(ArticleEntity articleEntity) throws SQLException {
        if (articleDao.update(articleEntity) == 0) {
            throw new IllegalArgumentException("文章不存在: " + articleEntity.getId());
        }
    }

    /**
     * 删除源文章，不直接删除索引。
     */
    public void deleteById(long articleId) throws SQLException {
        articleDao.deleteById(articleId);
    }

    /**
     * 离线读取完整文章行；不供增量消费者回查。
     */
    public List<ArticleEntity> listAll() throws SQLException {
        return articleDao.listAll();
    }
}
