package com.xhj.datasync.model.entity;

import lombok.Value;

/**
 * MerchantEntity
 *
 * @author XJks
 * @description 商家行，名称参与目标展示，enabled 决定其 SKU 是否进入搜索。
 */
@Value
public class MerchantEntity {
    /**
     * 商家主键。
     */
    long id;

    /**
     * 商家展示名。
     */
    String name;

    /**
     * 商家是否启用。
     */
    boolean enabled;
}
