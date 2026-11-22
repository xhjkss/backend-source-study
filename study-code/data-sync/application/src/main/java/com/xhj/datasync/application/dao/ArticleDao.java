package com.xhj.datasync.application.dao;

import com.xhj.datasync.model.entity.ArticleEntity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import javax.sql.DataSource;

/**
 * ArticleDao
 *
 * @author XJks
 * @description 只负责文章表的 JDBC 读写，不发送 MQ，不操作搜索索引。
 * TODO:每个操作自己取得并关闭连接，不在业务线程和消费线程之间共享 Connection。
 *   每次写操作仅一条 SQL，显式使用自动提交；H2 Trigger 的日志写入与该 SQL 在同一事务中。
 *   Trigger 和模拟日志表由示例环境安装，DAO 不实现采集协议。
 */
public class ArticleDao {
    /**
     * 连接来源，由使用方配置数据库类型与生命周期。
     */
    private final DataSource dataSource;

    /**
     * 保存连接来源，不在构造时创建表或启动服务。
     */
    public ArticleDao(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    // ==================== 业务写入：每次一条已提交 SQL ====================

    /**
     * 新增一篇文章；主键重复由数据库拒绝。
     */
    public void insert(ArticleEntity articleEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement preparedStatement =
                     connection.prepareStatement(
                             "INSERT INTO article (id, title, published) VALUES (?, ?, ?)")) {
            connection.setAutoCommit(true);
            preparedStatement.setLong(1, articleEntity.getId());
            preparedStatement.setString(2, articleEntity.getTitle());
            preparedStatement.setBoolean(3, articleEntity.isPublished());
            preparedStatement.executeUpdate();
        }
    }

    /**
     * 更新标题与发布状态，返回实际更新行数。
     */
    public int update(ArticleEntity articleEntity) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement preparedStatement =
                     connection.prepareStatement(
                             "UPDATE article SET title=?, published=? WHERE id=?")) {
            connection.setAutoCommit(true);
            preparedStatement.setString(1, articleEntity.getTitle());
            preparedStatement.setBoolean(2, articleEntity.isPublished());
            preparedStatement.setLong(3, articleEntity.getId());
            return preparedStatement.executeUpdate();
        }
    }

    /**
     * 删除文章；不存在时无须再次删除。
     */
    public void deleteById(long articleId) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement preparedStatement =
                     connection.prepareStatement("DELETE FROM article WHERE id=?")) {
            connection.setAutoCommit(true);
            preparedStatement.setLong(1, articleId);
            preparedStatement.executeUpdate();
        }
    }

    // ==================== 离线读取：不提供增量同步回查链 ====================

    /**
     * 一次查询读取文章行，供暂停业务写入和增量消费后的离线初始化使用。
     * TODO:调用方将查询结果转换为目标文档；本 DAO 不依赖目标文档，也不写索引。
     *   增量消费者使用 Dml 中的行数据，不调用本方法读取另一个时刻的源状态。
     */
    public List<ArticleEntity> listAll() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement preparedStatement =
                     connection.prepareStatement(
                             "SELECT id, title, published FROM article ORDER BY id");
             ResultSet resultSet = preparedStatement.executeQuery()) {
            List<ArticleEntity> articleEntityList = new ArrayList<>();
            while (resultSet.next()) {
                ArticleEntity articleEntity =
                        new ArticleEntity(
                                resultSet.getLong("id"),
                                resultSet.getString("title"),
                                resultSet.getBoolean("published"));
                articleEntityList.add(articleEntity);
            }
            return articleEntityList;
        }
    }
}
