-- =============================================================================
-- 03-dim.sql —— DIM 维度层 5 张表
-- -----------------------------------------------------------------------------
-- 维表统一收口在本文件，与事实表分家后，下游谁在 join 维表、谁只读事实表一眼可辨。
--
-- 维度层不分区：5 张都是小表（最大的 dim_user_zip 约 9.6 万行），全量装进内存也放得下，
-- 查询走全表扫描即可。事实表的分区策略见 sql/doris/05-dwd.sql。
--
-- 数据装载全部是 Doris 侧批处理（sql/doris/04-dim-load.sql），不起 Flink 作业：
--   1. dim_seller / dim_geo / dim_date 是静态维度，一次性装载即可
--   2. dim_product_zip / dim_user_zip 是 SCD2 拉链，只保留当前态与历史版本
-- 具体理由见 04-dim-load.sql 文件头与 docs/02 §1（表清单）/ §3（分区规范）。
--
-- 执行：MSYS_NO_PATHCONV=1 docker exec -i rt-doris-fe \
--         mysql -h127.0.0.1 -P9030 -uroot < sql/doris/03-dim.sql
-- =============================================================================

USE `realtime_dw`;

-- -----------------------------------------------------------------------------
-- 1. dim_seller —— 卖家维（全量覆盖，不做拉链）
-- -----------------------------------------------------------------------------
-- 为什么不做 SCD2：卖家属性只有城市/州，Olist 数据里不存在变更历史，
-- 强行做拉链只会得到一张每行 is_current=1 的宽表，没有信息增量。
-- 如果真实项目里卖家等级、评分会变，才值得上拉链。
CREATE TABLE IF NOT EXISTS `dim_seller` (
  `seller_id`              VARCHAR(32) NOT NULL COMMENT '卖家 ID',
  `seller_zip_code_prefix` VARCHAR(5)  COMMENT '邮编前 5 位',
  `seller_city`            VARCHAR(64) COMMENT '城市',
  `seller_state`           VARCHAR(8)  COMMENT '州，2 字母',
  `update_time`            DATETIME    COMMENT '写入时刻'
) ENGINE = OLAP
UNIQUE KEY(`seller_id`)
COMMENT '卖家维表，全量覆盖'
DISTRIBUTED BY HASH(`seller_id`) BUCKETS 1
PROPERTIES (
  "replication_num" = "1",
  "enable_unique_key_merge_on_write" = "true"
);


-- -----------------------------------------------------------------------------
-- 2. dim_geo —— 邮编维（一个邮编多个坐标点，去重成一对一）
-- -----------------------------------------------------------------------------
-- ods_geolocation 是 1,000,163 行、19,015 个邮编，平均一个邮编 52 个坐标点。
-- 直接拿它 join 事实表会让行数放大 52 倍。这里按邮编取坐标**均值**作为中心点，
-- 并保留点数 point_cnt 用于判断该中心点的可信度（点数少说明样本不足）。
--
-- 城市/州取该邮编下出现次数最多的值（近似众数）。Doris 没有 MODE 聚合函数，
-- 用「按邮编+城市分组计数，再取每组最大」的两段式实现，见 04-dim-load.sql。
CREATE TABLE IF NOT EXISTS `dim_geo` (
  `zip_prefix`  VARCHAR(5)    NOT NULL COMMENT '邮编前 5 位',
  `lat`         DECIMAL(10,6) COMMENT '纬度均值（中心点）',
  `lng`         DECIMAL(10,6) COMMENT '经度均值（中心点）',
  `point_cnt`   INT           COMMENT '该邮编下的原始坐标点数，越小越不可信',
  `city`        VARCHAR(64)   COMMENT '出现次数最多的城市',
  `state`       VARCHAR(8)    COMMENT '出现次数最多的州',
  `update_time` DATETIME      COMMENT '写入时刻'
) ENGINE = OLAP
UNIQUE KEY(`zip_prefix`)
COMMENT '邮编维表：geolocation 按邮编去重后的中心点'
DISTRIBUTED BY HASH(`zip_prefix`) BUCKETS 2
PROPERTIES (
  "replication_num" = "1",
  "enable_unique_key_merge_on_write" = "true"
);


-- -----------------------------------------------------------------------------
-- 3. dim_date —— 日历维（公共维度，全层复用）
-- -----------------------------------------------------------------------------
-- 覆盖 2016-01-01 ~ 2027-12-31，共 4,383 天。不按数据范围裁剪，而是给足前后余量：
-- DWS 做「同比/环比」时要往前找 365 天，日历表缺日期会让 join 静默丢行。
CREATE TABLE IF NOT EXISTS `dim_date` (
  `dt`          DATE        NOT NULL COMMENT '日期',
  `year`        INT         COMMENT '年',
  `quarter`     INT         COMMENT '季度 1~4',
  `month`       INT         COMMENT '月 1~12',
  `day`         INT         COMMENT '日 1~31',
  `week_of_year` INT        COMMENT '一年中的第几周 1~53',
  `weekday`     INT         COMMENT '星期几，1=周一 7=周日（ISO 8601）',
  `is_weekend`  TINYINT     COMMENT '1=周六周日',
  `date_str`    VARCHAR(10) COMMENT 'yyyy-MM-dd，便于字符串拼接'
) ENGINE = OLAP
UNIQUE KEY(`dt`)
COMMENT '日历维表，2016-01-01 ~ 2027-12-31'
DISTRIBUTED BY HASH(`dt`) BUCKETS 1
PROPERTIES (
  "replication_num" = "1",
  "enable_unique_key_merge_on_write" = "true"
);


-- -----------------------------------------------------------------------------
-- 4. dim_product_zip —— 商品维 SCD2 拉链
-- -----------------------------------------------------------------------------
-- 拉链表的三个标配列：start_date / end_date / is_current。
--   * 新版本插入时，先把旧版本的 end_date 补上、is_current 置 0，再插入新版本
--   * 查询当前态必须带 is_current = 1，否则一条商品会匹配多行
--   * end_date 用 '9999-12-31 23:59:59' 而不是 NULL，是为了让
--     BETWEEN start_date AND end_date 这种写法不需要额外判空
--
-- 主键含 start_date：同一 product_id 可以有多个历史版本，唯一性靠
-- (product_id, start_date) 保证。这是拉链表与普通维表在 Doris 上的核心区别。
CREATE TABLE IF NOT EXISTS `dim_product_zip` (
  `product_id`                VARCHAR(32) NOT NULL COMMENT '商品 ID',
  `start_date`                DATETIME    NOT NULL COMMENT '该版本生效时间',
  `product_category_name`     VARCHAR(64) COMMENT '葡语类目名',
  `category_name_en`          VARCHAR(64) COMMENT '英文类目名',
  `product_name_length`       INT         COMMENT '商品名长度',
  `product_description_length` INT        COMMENT '描述长度',
  `product_photos_qty`        INT         COMMENT '图片数',
  `product_weight_g`          INT         COMMENT '重量（克）',
  `product_length_cm`         INT         COMMENT '长（厘米）',
  `product_height_cm`         INT         COMMENT '高（厘米）',
  `product_width_cm`          INT         COMMENT '宽（厘米）',
  `end_date`                  DATETIME    COMMENT '该版本失效时间，当前版本为 9999-12-31 23:59:59',
  `is_current`                TINYINT     COMMENT '1=当前版本'
) ENGINE = OLAP
UNIQUE KEY(`product_id`, `start_date`)
COMMENT '商品维 SCD2 拉链表'
DISTRIBUTED BY HASH(`product_id`) BUCKETS 4
PROPERTIES (
  "replication_num" = "1",
  "enable_unique_key_merge_on_write" = "true"
);


-- -----------------------------------------------------------------------------
-- 5. dim_user_zip —— 用户维 SCD2 拉链（粒度是 customer_unique_id）
-- -----------------------------------------------------------------------------
-- **不能用 customer_id**：源数据里 99,441 个 customer_id 对应 99,441 个订单，是订单级
-- 主键；真正的人只有 96,096 个。按 customer_id 建拉链，每个客户只在下单那一刻出现
-- 一次、再无变更，拉链退化成订单快照，复购率与 RFM 全部失效（docs/02 §1）。
--
-- 差的那 3,345 就是复购人群，是本项目所有用户价值指标的分母。
CREATE TABLE IF NOT EXISTS `dim_user_zip` (
  `customer_unique_id` VARCHAR(32) NOT NULL COMMENT '自然人 ID，去重后 96,096 个',
  `start_date`         DATETIME    NOT NULL COMMENT '该版本生效时间',
  `customer_zip_code_prefix` VARCHAR(5) COMMENT '邮编前 5 位',
  `customer_city`      VARCHAR(64) COMMENT '城市',
  `customer_state`     VARCHAR(8)  COMMENT '州，2 字母',
  `end_date`           DATETIME    COMMENT '该版本失效时间，当前版本为 9999-12-31 23:59:59',
  `is_current`         TINYINT     COMMENT '1=当前版本'
) ENGINE = OLAP
UNIQUE KEY(`customer_unique_id`, `start_date`)
COMMENT '用户维 SCD2 拉链表，粒度 customer_unique_id'
DISTRIBUTED BY HASH(`customer_unique_id`) BUCKETS 4
PROPERTIES (
  "replication_num" = "1",
  "enable_unique_key_merge_on_write" = "true"
);