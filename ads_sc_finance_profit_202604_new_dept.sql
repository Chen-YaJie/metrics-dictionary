-- HIVE SQL
-- ******************************************************************** --
-- author: rachel_chen
-- create time: 2026/04/XX
-- description: 采销经营利润报表 - 2026年4月 快照数据（新6组架构）
-- 特殊说明：
--   本月产线组已切换为新6组（采销1-6组），但4月线下上传的财务费用
--   数据（ods_shangcai_cw_fymx）仍为旧7组口径（办公清洁部等），
--   无法回溯修改。解决方案：
--   1. 收入端：income_data按新6组筛选和输出（line_class_now新枚举值）
--   2. 费用分摊：shangcai_cost维持旧7组口径的CASE WHEN
--   3. 人员费用分摊基数（income_summary h1~h7）通过dept_1（即line1_now）
--      字段映射回旧7组，保证分摊基数与费用池口径一致
--   4. 最终SELECT中h_cost的CASE WHEN亦通过dept_1 IN(...)判断旧组归属
--   输出字段dept_group为新6组枚举值，供后续报表正常使用
-- ******************************************************************** --

SET spark.app.name=ads_sc_finance_profit_202604_new_dept;
set spark.dynamicAllocation.enabled = false;
set spark.driver.memory=512mb;
set spark.driver.cores=1;
set spark.executor.cores=4;
set spark.executor.instances=4;
set spark.executor.memory=4g;
set hive.cbo.enable=true;

-- 4月数据快照表，与主表结构一致，核验完毕后导入主备份表
CREATE TABLE IF NOT EXISTS ehsy.ads_sc_finance_profit_analysis_202604_new_dept
(
    year_month              STRING COMMENT '年月',
    id                      STRING COMMENT '唯一订单行ID',
    dept_1                  STRING COMMENT '一级产线',
    dept_2                  STRING COMMENT '二级产线',
    brand_id                STRING COMMENT '品牌ID',
    brand                   STRING COMMENT '品牌名称',
    supplier_code           STRING COMMENT '供应商编码',
    supplier_name           STRING COMMENT '供应商名称',
    responsible_person      STRING COMMENT '责任人',
    responsible_dept        STRING COMMENT '责任部门',
    sku_code                STRING COMMENT 'SKU编码',
    product_name            STRING COMMENT '产品名称',
    company_name_alias      STRING COMMENT '集团简称',
    partner_company_id      BIGINT COMMENT '集团ID',
    actual_ordering_company STRING COMMENT '实际下单公司',
    province_name           STRING COMMENT '省份',
    city_name               STRING COMMENT '城市',
    dept_group              STRING COMMENT '产线组（新6组）',
    is_ecological_business  STRING COMMENT '是否生态业务',
    traffic_source_type_desc STRING COMMENT '导流业务类型',
    nonstopflag             STRING COMMENT '是否直发（1-直发，0-非直发）',
    income                  DECIMAL(18, 2) COMMENT '总收入',
    direct_sales_income     DECIMAL(18, 2) COMMENT '直发收入',
    non_direct_sales_income DECIMAL(18, 2) COMMENT '非直发收入',
    cost                    DECIMAL(18, 2) COMMENT '基础成本',
    gross_profit            DECIMAL(18, 2) COMMENT '毛利润（收入-成本）',
    gross_profit_margin     DECIMAL(10, 4) COMMENT '毛利率（毛利润/收入）',
    h_cost                  DECIMAL(18, 2) COMMENT '产线组人员费用',
    h_cost_margin           DECIMAL(10, 4) COMMENT '产线组人员费用率',
    sps_h_cost              DECIMAL(18, 2) COMMENT 'SPS服务组人员费用',
    sps_h_cost_margin       DECIMAL(10, 4) COMMENT 'SPS服务组人员费用率',
    d_operations            DECIMAL(18, 2) COMMENT '产线组运营费用',
    d_opera_margin          DECIMAL(10, 4) COMMENT '产线组运营费用率',
    sps_d_operations        DECIMAL(18, 2) COMMENT 'SPS服务组运营费用',
    sps_d_opera_margin      DECIMAL(10, 4) COMMENT 'SPS服务组运营费用率',
    freight                 DECIMAL(18, 2) COMMENT '产线组物流运费',
    freight_margin          DECIMAL(10, 4) COMMENT '产线组物流费用率',
    sps_freight             DECIMAL(18, 2) COMMENT 'SPS服务组物流运费',
    sps_freight_margin      DECIMAL(10, 4) COMMENT 'SPS服务组物流费用率',
    store_cost              DECIMAL(18, 2) COMMENT '产线组仓储成本',
    store_cost_margin       DECIMAL(10, 4) COMMENT '产线组仓储费用率',
    sps_store_cost          DECIMAL(18, 2) COMMENT 'SPS服务组仓储成本',
    sps_store_cost_margin   DECIMAL(10, 4) COMMENT 'SPS服务组仓储费用率',
    pack_cost               DECIMAL(18, 2) COMMENT '产线组包材成本',
    pack_cost_margin        DECIMAL(10, 4) COMMENT '产线组包材费用率',
    sps_pack_cost           DECIMAL(18, 2) COMMENT 'SPS服务组包材成本',
    sps_pack_cost_margin    DECIMAL(10, 4) COMMENT 'SPS服务组包材费用率',
    ptfw_cost               DECIMAL(18, 2) COMMENT '产线组平台服务成本',
    ptfw_cost_margin        DECIMAL(10, 4) COMMENT '产线组平台服务费用率',
    sps_ptfw_cost           DECIMAL(18, 2) COMMENT 'SPS服务组平台服务成本',
    sps_ptfw_cost_margin    DECIMAL(10, 4) COMMENT 'SPS服务组平台服务费用率',
    zcjz_cost               DECIMAL(18, 2) COMMENT '产线组总资产减值损失',
    zcjz_cost_margin        DECIMAL(10, 4) COMMENT '产线组资产减值损失率',
    sps_zcjz_cost           DECIMAL(18, 2) COMMENT 'SPS服务组总资产减值损失',
    sps_zcjz_cost_margin    DECIMAL(10, 4) COMMENT 'SPS服务组资产减值损失率',
    qt_h_cost               DECIMAL(18, 2) COMMENT '产线组前台人员费用分摊',
    qt_h_cost_margin        DECIMAL(10, 4) COMMENT '产线组前台人员费用分摊费率',
    sps_qt_h_cost           DECIMAL(18, 2) COMMENT 'SPS服务组前台人员费用分摊',
    sps_qt_h_cost_margin    DECIMAL(10, 4) COMMENT 'SPS服务组前台人员费用分摊费率',
    zht_h_cost              DECIMAL(18, 2) COMMENT '产线组中后台人员费用分摊',
    zht_h_cost_margin       DECIMAL(10, 4) COMMENT '产线组中后台人员费用分摊费率',
    sps_zht_h_cost          DECIMAL(18, 2) COMMENT 'SPS服务组中后台人员费用分摊',
    sps_zht_h_cost_margin   DECIMAL(10, 4) COMMENT 'SPS服务组中后台人员费用分摊费率',
    fzwysd_cost             DECIMAL(18, 2) COMMENT '产线组房租物业水电成本',
    fzwysd_cost_margin      DECIMAL(10, 4) COMMENT '产线组房租物业水电费用率',
    sps_fzwysd_cost         DECIMAL(18, 2) COMMENT 'SPS服务组房租物业水电成本',
    sps_fzwysd_cost_margin  DECIMAL(10, 4) COMMENT 'SPS服务组房租物业水电费用率',
    qzht_qt_cost            DECIMAL(18, 2) COMMENT '产线组前中后台其他分摊费用',
    qzht_qt_cost_margin     DECIMAL(10, 4) COMMENT '产线组前中后台其他分摊费用费率',
    sps_qzht_qt_cost        DECIMAL(18, 2) COMMENT 'SPS服务组前中后台其他分摊费用',
    sps_qzht_qt_cost_margin DECIMAL(10, 4) COMMENT 'SPS服务组前中后台其他分摊费用费率',
    raxwell_cost            DECIMAL(10, 4) COMMENT '产线组其他分摊费用',
    raxwell_cost_margin     DECIMAL(10, 4) COMMENT '产线组其他分摊费用费率',
    sps_raxwell_cost        DECIMAL(10, 4) COMMENT 'SPS服务组其他分摊费用',
    sps_raxwell_cost_margin DECIMAL(10, 4) COMMENT 'SPS服务组其他分摊费用费率'
)
    COMMENT '采销经营利润报表-2026年4月快照-新6组架构（费用按旧7组分摊）';

--------------------------------------------------------------
WITH service_dept AS (
    SELECT DISTINCT supplier_code, responsible_person, responsible_dept
    FROM ehsy.ads_sps_procurement_list
    WHERE year_month_day = '20260528' -- 需手动调整为4月内有效采购快照日期
),

-- ------------ 模块1：收入数据（按维度聚合） ------------
-- 注意：line_class_now已更新为新6组枚举值（采销1-6组）
income_data AS (
    SELECT DATE_FORMAT(spc.`date`, 'yyyyMM')                                  AS year_month,
           spc.id,
           spc.line1_now                                                      AS dept_1,
           spc.line2_now                                                      AS dept_2,
           spc.brand_id,
           spc.brand_name                                                     AS brand,
           spc.srm_supplier_no                                                AS supplier_code,
           spc.supplier_name,
           sd.responsible_person,
           sd.responsible_dept,
           spc.origin                                                         AS so_name,
           spc.po_name,
           spc.sku_code,
           spc.product_name,
           spc.company_name_alias,
           spc.partner_company_id,
           spc.actual_ordering_company,
           spc.province_name,
           spc.city_name,
           spc.line_class_now                                                 AS dept_group,  -- 新6组
           spc.is_ecological_business,
           spc.traffic_source_type_desc,
           spc.nonstopflag,
           SUM(spc.po_income)                                                 AS income,
           SUM(CASE WHEN spc.nonstopflag = '1' THEN spc.po_income ELSE 0 END) AS direct_sales_income,
           SUM(CASE
                   WHEN spc.nonstopflag = '0' OR spc.nonstopflag IS NULL THEN spc.po_income
                   ELSE 0 END)                                                AS non_direct_sales_income
    FROM ehsy.ads_sales_purchase_connection spc
             LEFT JOIN service_dept sd ON spc.srm_supplier_no = sd.supplier_code
    WHERE DATE_FORMAT(spc.`date`, 'yyyyMM') = '202604'                        -- 仅取4月数据
      AND spc.line_class_now IN
          ('采销1组', '采销2组', '采销3组', '采销4组', '采销5组', '采销6组') -- 新6组枚举值
      AND spc.cs_gbfl NOT IN ('不计入收入成本', '费用', '其他-技术服务（广告费）')
      AND spc.is_promotion_xixia = 0
      AND spc.order_sub_type != '呆滞'
    GROUP BY DATE_FORMAT(spc.`date`, 'yyyyMM'), spc.id, spc.line1_now, spc.line2_now, spc.brand_id,
             spc.brand_name, spc.srm_supplier_no, spc.supplier_name, sd.responsible_person,
             sd.responsible_dept, spc.origin, spc.po_name, spc.sku_code, spc.product_name,
             spc.company_name_alias, spc.partner_company_id, spc.actual_ordering_company,
             spc.province_name, spc.city_name, spc.line_class_now,
             spc.is_ecological_business, spc.traffic_source_type_desc, spc.nonstopflag
),

-- ------------ 1.1 so+po+sku维度总收入 ------------
income_sum_by_so_po_sku AS (
    SELECT year_month,
           so_name,
           po_name,
           sku_code,
           SUM(CASE WHEN income > 0 THEN income ELSE 0 END)                                      AS total_income,
           SUM(CASE WHEN (income > 0 AND supplier_name IS NOT NULL) THEN income ELSE 0 END)      AS total_sps_income
    FROM income_data
    GROUP BY year_month, so_name, po_name, sku_code
),

-- ------------ 1.2 so+sku维度总收入 ------------
income_sum_by_so_sku AS (
    SELECT year_month,
           so_name,
           sku_code                                                                               AS sku,
           SUM(CASE WHEN income > 0 THEN income ELSE 0 END)                                      AS total_income,
           SUM(CASE WHEN (income > 0 AND supplier_name IS NOT NULL) THEN income ELSE 0 END)      AS total_sps_income
    FROM income_data
    GROUP BY year_month, so_name, sku_code
),

-- ------------ 1.3 sku维度总收入 ------------
income_sum_by_sku AS (
    SELECT year_month,
           sku_code                                                                               AS sku,
           SUM(CASE WHEN (income > 0 AND sku_code IS NOT NULL AND is_ecological_business != '1')
                        THEN income ELSE 0 END)                                                  AS total_income,
           SUM(CASE WHEN (income > 0 AND supplier_name IS NOT NULL AND is_ecological_business != '1')
                        THEN income ELSE 0 END)                                                  AS total_sps_income
    FROM income_data
    GROUP BY year_month, sku_code
),

-- ------------ 模块2：基础成本数据 ------------
cost_data AS (
    SELECT DATE_FORMAT(spc.`date`, 'yyyyMM') AS year_month,
           spc.id,
           spc.origin                        AS so_name,
           spc.po_name,
           spc.sku_code,
           SUM(
               CASE
                   WHEN CAST((CASE
                                  WHEN spc.cs_sub_cost IS NOT NULL AND spc.cs_sub_cost <> 0
                                      THEN spc.cs_sub_cost
                                  ELSE spc.po_cost END -
                              COALESCE(spc.cs_devaluation, 0)) AS DECIMAL(18, 4)) = 0
                       THEN 0
                   ELSE CASE
                            WHEN sbca.cost IS NULL THEN (CASE
                                                             WHEN spc.cs_sub_cost IS NOT NULL AND spc.cs_sub_cost <> 0
                                                                 THEN spc.cs_sub_cost
                                                             ELSE spc.po_cost END -
                                                         COALESCE(spc.cs_devaluation, 0))
                            ELSE sbca.cost END
                   END
           )                                 AS cost
    FROM ehsy.ads_sales_purchase_connection spc
             LEFT JOIN (SELECT sku_code, journal_entries, so, po, SUM(cost) AS cost
                        FROM ehsy.ods_erp_dim_self_brand_cost_adjust
                        GROUP BY sku_code, journal_entries, so, po) sbca
                       ON spc.sku_code = sbca.sku_code AND spc.name = sbca.journal_entries
                           AND spc.origin = sbca.so AND spc.po_name = sbca.po
    WHERE DATE_FORMAT(spc.`date`, 'yyyyMM') = '202604'
      AND spc.line_class_now IN
          ('采销1组', '采销2组', '采销3组', '采销4组', '采销5组', '采销6组')
      AND spc.cs_gbfl NOT IN ('不计入收入成本', '费用', '其他-技术服务（广告费）')
      AND spc.is_promotion_xixia = 0
      AND spc.order_sub_type != '呆滞'
    GROUP BY DATE_FORMAT(spc.`date`, 'yyyyMM'), spc.id, spc.origin, spc.po_name, spc.sku_code
),

-- ------------ 模块3：财务费用明细（shangcai_cw_fymx）------------
-- 【4月特殊处理】：财务费用数据仍为旧7组口径，CASE WHEN保持旧组名不变
shangcai_cost AS (
    SELECT year_month,
           -- 旧7组产线组人员费用（h_cost1~h7 对应 办公清洁部~低压电气部）
           SUM(CASE WHEN dept_2 = '办公清洁部' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS h_cost1,
           SUM(CASE WHEN dept_2 = '物料搬运部' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS h_cost2,
           SUM(CASE WHEN dept_2 = '工具器具部' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS h_cost3,
           SUM(CASE WHEN dept_2 = '劳保安全部' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS h_cost4,
           SUM(CASE WHEN dept_2 = '化工检测部' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS h_cost5,
           SUM(CASE WHEN dept_2 = '机械流体部' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS h_cost6,
           SUM(CASE WHEN dept_2 = '低压电气部' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS h_cost7,
           -- 采销中心其余（非7组）人员费用
           SUM(CASE WHEN dept_1 = '采销中心'
                         AND (dept_2 NOT IN ('办公清洁部', '物料搬运部', '工具器具部', '劳保安全部',
                                             '化工检测部', '机械流体部', '低压电气部') OR dept_2 IS NULL)
                         AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS h_cost8,
           -- SPS服务组人员费用（组织不变，口径不变）
           SUM(CASE WHEN dept_2 = '供应商服务1组' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS sps_h_cost1,
           SUM(CASE WHEN dept_2 = '供应商服务2组' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS sps_h_cost2,
           SUM(CASE WHEN dept_2 = '供应商服务3组' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS sps_h_cost3,
           SUM(CASE WHEN dept_2 = '供应商服务4组' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS sps_h_cost4,
           SUM(CASE WHEN dept_2 = '供应商服务5组' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS sps_h_cost5,
           SUM(CASE WHEN dept_2 = 'VIP组' AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS sps_h_cost6,
           SUM(CASE WHEN (
               (dept_1 = '战略伙伴服务部'
                    AND (dept_2 NOT IN ('供应商服务1组', '供应商服务2组', '供应商服务3组',
                                        '供应商服务4组', '供应商服务5组', 'VIP组') OR dept_2 IS NULL)
                    AND summary_subject IN ('人员费用', '人事外包'))
               OR
               (dept_1 = '采销中心'
                    AND (dept_2 != '战略伙伴服务部' OR dept_2 IS NULL)
                    AND summary_subject IN ('人员费用', '人事外包'))
               ) THEN amount ELSE 0 END)                                                         AS sps_h_cost7,
           -- 运营/物流/包材/平台服务/资产减值/房租水电/前台/中后台/其他分摊（与原版一致）
           SUM(CASE WHEN dept_1 = '采销中心'
                         AND summary_subject IN ('差旅招待费', '办公费用', '品牌与市场', '专业服务')
                        THEN amount ELSE 0 END)                                                  AS d_operations_cost,
           SUM(CASE WHEN dept_1 != '瑞氪维尔工业' AND summary_subject = '物流运费'
                        THEN amount ELSE 0 END)                                                  AS total_freight,
           SUM(CASE WHEN dept_1 = '狮行物流' AND dept_2 = '区域物流中心'
                         AND summary_subject IN ('差旅招待费', '办公费用', '折旧及摊销', '专业服务')
                        THEN amount ELSE 0 END)                                                  AS qywl_cost3,
           SUM(CASE WHEN dept_1 = '狮行物流' AND summary_subject = '包材物料'
                        THEN amount ELSE 0 END)                                                  AS sc_pack_cost,
           SUM(CASE WHEN dept_1 IN ('数销中心', '销采中心')
                         AND (dept_2 NOT IN ('客户开发及投标中心', '营销市场中心') OR dept_2 IS NULL)
                         AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS qt_h_cost,
           SUM(CASE WHEN (
               (dept_1 NOT IN ('数销中心', '销采中心', '采销中心', '瑞氪维尔工业', '战略伙伴服务部')
                    AND (dept_2 NOT IN ('区域物流中心') OR dept_2 IS NULL))
               OR (dept_2 IN ('客户开发及投标中心', '营销市场中心'))
               ) AND summary_subject IN ('人员费用', '人事外包')
                        THEN amount ELSE 0 END)                                                  AS zht_h_cost,
           SUM(CASE WHEN dept_1 != '瑞氪维尔工业'
                         AND (dept_2 NOT IN ('区域物流中心') OR dept_2 IS NULL)
                         AND summary_subject = '租金物业费'
                        THEN amount ELSE 0 END)                                                  AS fzwysd_cost,
           SUM(CASE WHEN dept_1 NOT IN ('采销中心', '瑞氪维尔工业')
                         AND (dept_2 NOT IN ('区域物流中心') OR dept_2 IS NULL)
                         AND summary_subject IN ('资产处置收益', '专业服务', '折旧及摊销',
                                                 '品牌与市场', '差旅招待费', '办公费用', '财务费用')
                        THEN amount ELSE 0 END)                                                  AS qzht_qt_cost1,
           SUM(CASE WHEN dept_1 = '采销中心'
                         AND summary_subject IN ('资产处置收益', '折旧及摊销', '财务费用')
                        THEN amount ELSE 0 END)                                                  AS qzht_qt_cost2,
           SUM(CASE WHEN dept_2 = '区域物流中心' AND summary_subject = '资产处置收益'
                        THEN amount ELSE 0 END)                                                  AS qzht_qt_cost3,
           SUM(CASE WHEN summary_subject = '税金及附加' THEN amount ELSE 0 END)                  AS qzht_qt_cost4,
           SUM(CASE WHEN dept_1 != '瑞氪维尔工业'
                         AND budget_subject != '应收坏账准备'
                         AND summary_subject = '资产减值损失'
                        THEN amount ELSE 0 END)                                                  AS sc_zcjz_cost
    FROM ehsy.ods_shangcai_cw_fymx
    WHERE year_month = '202604'
      AND pt = '20260527'
      AND (dept_1 NOT IN ('Westingarea海外事业部', '瑞氪维尔工业') OR dept_1 IS NULL)
      AND (dept_2 NOT IN ('RX项目部', 'RX订单部', '瑞氪维尔工业') OR dept_2 IS NULL)
    GROUP BY year_month
),

-- ------------ 模块4：区域物流费用 ------------
quyuwuliu_cost AS (
    SELECT year_month,
           SUM(CASE WHEN remark IN ('中心仓&驿站', '其他') THEN amount ELSE 0 END) AS qywl_cost1,
           SUM(CASE WHEN remark = '配送站' THEN amount ELSE 0 END)                 AS qywl_cost2,
           SUM(CASE WHEN summary_subject = '租金物业费'
                         AND remark NOT IN ('中心仓&驿站', '其他', '配送站')
                        THEN amount ELSE 0 END)                                    AS fzwysd_cost2
    FROM ehsy.ods_quyuwuliu_cost_fymx
    WHERE year_month = '202604'
      AND pt = '20260527'
    GROUP BY year_month
),

-- ------------ 模块5：物流运费明细 ------------
abfys_freight_sum AS (
    SELECT DATE_FORMAT(abfys.`date`, 'yyyyMM')         AS year_month,
           origin                                      AS so_name,
           po_name,
           sku_code                                    AS sku,
           SUM(COALESCE(cgzt_yf, 0) + COALESCE(cc_fentan, 0) + COALESCE(cg_fentan, 0)
               + COALESCE(cjdb, 0) + COALESCE(sh_yf, 0)) AS total_freight
    FROM ehsy.ads_bi_ys_fright_share abfys
    GROUP BY DATE_FORMAT(abfys.`date`, 'yyyyMM'), origin, po_name, sku_code
),

freight_total AS (
    SELECT DISTINCT afs.year_month,
                    idt.id,
                    afs.so_name,
                    afs.po_name,
                    afs.sku,
                    CASE
                        WHEN (idt.income <= 0 OR idt.sku_code IS NULL) THEN 0
                        WHEN isb.total_income = 0 THEN 0
                        ELSE (idt.income / isb.total_income) * afs.total_freight
                        END AS ftyf_5,
                    CASE
                        WHEN (idt.income <= 0 OR idt.supplier_name IS NULL) THEN 0
                        WHEN isb.total_income = 0 THEN 0
                        ELSE (idt.income / isb.total_sps_income) * afs.total_freight
                        END AS sps_ftyf_5
    FROM abfys_freight_sum afs
             LEFT JOIN income_data idt
                       ON afs.so_name = idt.so_name
                           AND idt.year_month = afs.year_month
                           AND afs.po_name = idt.po_name
                           AND afs.sku = idt.sku_code
             LEFT JOIN income_sum_by_so_po_sku isb
                       ON afs.so_name = isb.so_name
                           AND isb.year_month = afs.year_month
                           AND afs.po_name = isb.po_name
                           AND afs.sku = isb.sku_code
    WHERE afs.year_month = '202604'
      AND idt.id IS NOT NULL
),

-- ------------ 模块6：配送站收入 ------------
distribution_income AS (
    SELECT DISTINCT DATE_FORMAT(abcd.second_actual_arivall_date, 'yyyyMM')              AS year_month,
                    income_data.id                                                      AS id,
                    abcd.udf4                                                           AS so_name,
                    abcd.sku,
                    CASE WHEN income_data.income > 0 THEN income_data.income ELSE 0 END AS income,
                    CASE WHEN (income_data.income > 0 AND income_data.supplier_name IS NOT NULL)
                             THEN income_data.income ELSE 0 END                         AS sps_income
    FROM ehsy.ads_bi_ck_delivery_terminal_detail abcd
             LEFT JOIN income_data
                       ON abcd.udf4 = income_data.so_name
                           AND abcd.sku = income_data.sku_code
                           AND DATE_FORMAT(abcd.second_actual_arivall_date, 'yyyyMM') = income_data.year_month
    WHERE abcd.delivery_terminal_code IS NOT NULL
      AND abcd.delivery_terminal_code != ''
),

-- ------------ 模块7：瑞氪维尔采购成本 ------------
raxwell_cost AS (
    SELECT DATE_FORMAT(`date`, 'yyyyMM')    AS year_month,
           SUM(COALESCE(cs_x_move_cost, 0)) AS raxwell_total_cost
    FROM ehsy.ads_sales_purchase_connection
    WHERE supplier_name LIKE '%瑞氪维尔%'
      AND DATE_FORMAT(`date`, 'yyyyMM') = '202604'
      AND line_class_now IN
          ('采销1组', '采销2组', '采销3组', '采销4组', '采销5组', '采销6组')
      AND cs_gbfl NOT IN ('不计入收入成本', '费用', '其他-技术服务（广告费）')
      AND is_promotion_xixia = 0
      AND order_sub_type != '呆滞'
    GROUP BY DATE_FORMAT(`date`, 'yyyyMM')
),

-- ------------ 模块8：平台服务成本 ------------
spfn_agg AS (
    SELECT year_month,
           so_name,
           sku,
           SUM(amount) AS total_amount
    FROM ehsy.ods_sc_ptfw_fymx_new
    WHERE year_month = '202604'
      AND pt = '20260527'
    GROUP BY year_month, so_name, sku
),

ptfw_cost1 AS (
    SELECT DISTINCT spfn.year_month,
                    income_data.id,
                    spfn.so_name,
                    spfn.sku,
                    CASE
                        WHEN income_data.income <= 0 THEN 0
                        WHEN isbss.total_income = 0 OR isbss.total_income IS NULL THEN 0
                        ELSE (income_data.income / isbss.total_income) * spfn.total_amount
                        END AS ptfw_cost1,
                    CASE
                        WHEN (income_data.income <= 0 OR income_data.supplier_name IS NULL) THEN 0
                        WHEN isbss.total_income = 0 OR isbss.total_income IS NULL THEN 0
                        ELSE (income_data.income / isbss.total_sps_income) * spfn.total_amount
                        END AS sps_ptfw_cost1
    FROM spfn_agg spfn
             LEFT JOIN income_data
                       ON spfn.so_name = income_data.so_name
                           AND spfn.sku = income_data.sku_code
                           AND spfn.year_month = income_data.year_month
             LEFT JOIN income_sum_by_so_sku isbss
                       ON spfn.so_name = isbss.so_name
                           AND spfn.sku = isbss.sku
                           AND spfn.year_month = isbss.year_month
),

ptfw1_add_summary AS (
    SELECT year_month, SUM(COALESCE(amount, 0)) AS ptfw_cost1_all
    FROM ehsy.ods_sc_ptfw_fymx_new
    WHERE year_month = '202604'
      AND pt = '20260527'
    GROUP BY year_month
),

ptfw_cost3 AS (
    SELECT year_month,
           id,
           SUM(share_amount) AS sum_share
    FROM ehsy.ads_sc_ptfw_add
    WHERE year_month = '202604'
    GROUP BY year_month, id
),

ptfw_cost4 AS (
    SELECT year_month, SUM(COALESCE(amount_more, 0)) AS ptfw_cost4
    FROM ehsy.ads_sc_ptfw_add
    WHERE year_month = '202604'
    GROUP BY year_month
),

-- ------------ 模块9：资产减值损失（zcjz_cost1）------------
-- base需保留202512起以计算202604对应上月差值，diff只取202604
base AS (
    SELECT b.code                                           AS sku,
           DATE_FORMAT(TO_DATE(a.caccountperiod), 'yyyyMM') AS biz_month,
           SUM(COALESCE(NULLIF(CAST(a.vbdef17 AS DECIMAL(18, 4)), 0), 0) *
               CAST(a.nnum AS DECIMAL(18, 2)))              AS total_depreciation_amt
    FROM ods_yonbip_ia_i5bill_b a
             LEFT JOIN ods_yonbip_bd_material b
                       ON a.cinventoryid = b.pk_material AND b.pt = '20260527'
    WHERE a.dr = 0
      AND a.pt = '20260527'
      AND CONCAT(SUBSTR(a.caccountperiod, 1, 4), SUBSTR(a.caccountperiod, 6, 2)) >= '202512'
    GROUP BY b.code, DATE_FORMAT(TO_DATE(a.caccountperiod), 'yyyyMM')
),

diff AS (
    SELECT cur.sku,
           cur.biz_month,
           (cur.total_depreciation_amt - COALESCE(prev.total_depreciation_amt, 0)) AS zcjz_cost1
    FROM base cur
             LEFT JOIN base prev ON cur.sku = prev.sku
                 AND prev.biz_month = DATE_FORMAT(
                         ADD_MONTHS(FROM_UNIXTIME(UNIX_TIMESTAMP(CONCAT(cur.biz_month, '01'), 'yyyyMMdd')), -1),
                         'yyyyMM')
    WHERE cur.biz_month = '202604'  -- 仅取4月
),

diff_sum AS (
    SELECT biz_month AS year_month,
           sku,
           SUM(zcjz_cost1) AS sub_zcjz_cost1
    FROM diff
    GROUP BY biz_month, sku
),

zcjz_cost1 AS (
    SELECT diff_sum.year_month,
           income_data.id,
           diff_sum.sku,
           CASE
               WHEN (income_data.income <= 0 OR income_data.sku_code IS NULL
                     OR income_data.is_ecological_business = '1') THEN 0
               WHEN isbs.total_income = 0 OR isbs.total_income IS NULL THEN 0
               ELSE (income_data.income / isbs.total_income) * diff_sum.sub_zcjz_cost1
               END AS zcjz_cost1,
           CASE
               WHEN (income_data.income <= 0 OR income_data.supplier_name IS NULL
                     OR income_data.is_ecological_business = '1') THEN 0
               WHEN isbs.total_income = 0 OR isbs.total_income IS NULL THEN 0
               ELSE (income_data.income / isbs.total_sps_income) * diff_sum.sub_zcjz_cost1
               END AS sps_zcjz_cost1
    FROM diff_sum
             LEFT JOIN income_data ON diff_sum.sku = income_data.sku_code
                 AND diff_sum.year_month = income_data.year_month
             LEFT JOIN income_sum_by_sku isbs ON diff_sum.sku = isbs.sku
                 AND diff_sum.year_month = isbs.year_month
),

-- ------------ 模块10：前台分摊人力成本 ------------
-- 【注意】原CTE无日期过滤，此处补充 year_month = '202604'
qt_h_cost1 AS (
    SELECT year_month,
           id,
           SUM(share_amount)     AS qt_h_cost1,
           SUM(sps_share_amount) AS sps_qt_h_cost1
    FROM ads_sc_qt_cost1
    WHERE year_month = '202604'
    GROUP BY year_month, id
),

qt_h_cost2 AS (
    SELECT year_month,
           id,
           SUM(share_amount)     AS qt_h_cost2,
           SUM(sps_share_amount) AS sps_qt_h_cost2
    FROM ads_sc_qt_cost2
    WHERE year_month = '202604'
    GROUP BY year_month, id
),

-- ------------ 模块11：收入汇总 ------------
-- 【4月核心改动】h1~h7 income汇总从 dept_group='旧组名' 改为 dept_1 IN(一级产线枚举值)
-- 保证分摊基数与旧7组财务费用池口径一致
income_summary AS (
    SELECT id.year_month,
           SUM(id.income)                                                                         AS total_all_income,
           SUM(CASE WHEN id.is_ecological_business != '1' THEN id.income ELSE 0 END)              AS total_all_zy_income,
           SUM(CASE WHEN id.is_ecological_business != '1' AND id.supplier_name IS NOT NULL
                        THEN id.income ELSE 0 END)                                                AS total_all_sps_zy_income,
           SUM(CASE WHEN id.supplier_name IS NOT NULL THEN id.income ELSE 0 END)                  AS total_sps_all_income,
           -- h1: 办公清洁部 → dept_1 IN ('办公','清洁','企业福礼')
           SUM(CASE WHEN id.dept_1 IN ('办公', '清洁', '企业福礼') THEN id.income ELSE 0 END)     AS total_h1_income,
           -- h2: 物料搬运部 → dept_1 IN ('搬运','存储','工位','包材','建工材料')
           SUM(CASE WHEN id.dept_1 IN ('搬运', '存储', '工位', '包材', '建工材料')
                        THEN id.income ELSE 0 END)                                                AS total_h2_income,
           -- h3: 工具器具部 → dept_1 IN ('工具','工具耗材','磨具','刀具','量具','机床','焊接')
           SUM(CASE WHEN id.dept_1 IN ('工具', '工具耗材', '磨具', '刀具', '量具', '机床', '焊接')
                        THEN id.income ELSE 0 END)                                                AS total_h3_income,
           -- h4: 劳保安全部 → dept_1 IN ('劳保','消防','安全','紧急救护')
           SUM(CASE WHEN id.dept_1 IN ('劳保', '消防', '安全', '紧急救护')
                        THEN id.income ELSE 0 END)                                                AS total_h4_income,
           -- h5: 化工检测部 → dept_1 IN ('润滑','车间化学品','胶粘','实验室产品','工业检测')
           SUM(CASE WHEN id.dept_1 IN ('润滑', '车间化学品', '胶粘', '实验室产品', '工业检测')
                        THEN id.income ELSE 0 END)                                                AS total_h5_income,
           -- h6: 机械流体部 → dept_1 IN ('泵','管阀','密封','机械','皮带','轴承','液压','气动','紧固')
           SUM(CASE WHEN id.dept_1 IN ('泵', '管阀', '密封', '机械', '皮带', '轴承', '液压', '气动', '紧固')
                        THEN id.income ELSE 0 END)                                                AS total_h6_income,
           -- h7: 低压电气部 → dept_1 IN ('低压','工控','电工','制冷','暖通','照明')
           SUM(CASE WHEN id.dept_1 IN ('低压', '工控', '电工', '制冷', '暖通', '照明')
                        THEN id.income ELSE 0 END)                                                AS total_h7_income,
           -- SPS各组收入（按responsible_dept，组织不变）
           SUM(CASE WHEN id.responsible_dept = '供应商服务1组' THEN id.income ELSE 0 END)         AS total_sps_h1_income,
           SUM(CASE WHEN id.responsible_dept = '供应商服务2组' THEN id.income ELSE 0 END)         AS total_sps_h2_income,
           SUM(CASE WHEN id.responsible_dept = '供应商服务3组' THEN id.income ELSE 0 END)         AS total_sps_h3_income,
           SUM(CASE WHEN id.responsible_dept = '供应商服务4组' THEN id.income ELSE 0 END)         AS total_sps_h4_income,
           SUM(CASE WHEN id.responsible_dept = '供应商服务5组' THEN id.income ELSE 0 END)         AS total_sps_h5_income,
           SUM(CASE WHEN id.responsible_dept = 'VIP组' THEN id.income ELSE 0 END)                 AS total_sps_h6_income,
           SUM(id.non_direct_sales_income)                                                        AS total_non_direct_income,
           SUM(CASE WHEN id.supplier_name IS NOT NULL
                        THEN id.non_direct_sales_income ELSE 0 END)                               AS total_sps_non_direct_income
    FROM income_data id
    WHERE id.income > 0
    GROUP BY id.year_month
),

-- ------------ 模块12：总指标聚合 ------------
base_kpi AS (
    SELECT id.year_month,
           id.id,
           id.dept_1,
           id.dept_2,
           id.brand_id,
           id.brand,
           id.supplier_code,
           id.supplier_name,
           id.responsible_person,
           id.responsible_dept,
           id.sku_code,
           id.product_name,
           id.company_name_alias,
           id.partner_company_id,
           id.actual_ordering_company,
           id.province_name,
           id.city_name,
           id.dept_group,
           id.is_ecological_business,
           id.traffic_source_type_desc,
           id.nonstopflag,
           id.income,
           id.direct_sales_income,
           id.non_direct_sales_income,
           COALESCE(cd.cost, 0)                                                  AS cost,
           id.income - COALESCE(cd.cost, 0)                                      AS gross_profit,
           CASE
               WHEN id.income = 0 THEN 0
               ELSE ROUND((id.income - COALESCE(cd.cost, 0)) / id.income, 4) END AS gross_profit_margin,
           isum.total_all_income,
           isum.total_all_zy_income,
           isum.total_all_sps_zy_income,
           isum.total_sps_all_income,
           isum.total_h1_income,
           isum.total_h2_income,
           isum.total_h3_income,
           isum.total_h4_income,
           isum.total_h5_income,
           isum.total_h6_income,
           isum.total_h7_income,
           isum.total_sps_h1_income,
           isum.total_sps_h2_income,
           isum.total_sps_h3_income,
           isum.total_sps_h4_income,
           isum.total_sps_h5_income,
           isum.total_sps_h6_income,
           isum.total_non_direct_income,
           isum.total_sps_non_direct_income,
           di.total_distribution_income,
           di.total_sps_distribution_income,
           pc1.total_ptfw_cost1,
           pc1.total_sps_ptfw_cost1,
           sc.h_cost1                                                            AS total_h_cost1,
           sc.h_cost2                                                            AS total_h_cost2,
           sc.h_cost3                                                            AS total_h_cost3,
           sc.h_cost4                                                            AS total_h_cost4,
           sc.h_cost5                                                            AS total_h_cost5,
           sc.h_cost6                                                            AS total_h_cost6,
           sc.h_cost7                                                            AS total_h_cost7,
           sc.h_cost8                                                            AS total_h_cost8,
           sc.sps_h_cost1                                                        AS total_sps_h_cost1,
           sc.sps_h_cost2                                                        AS total_sps_h_cost2,
           sc.sps_h_cost3                                                        AS total_sps_h_cost3,
           sc.sps_h_cost4                                                        AS total_sps_h_cost4,
           sc.sps_h_cost5                                                        AS total_sps_h_cost5,
           sc.sps_h_cost6                                                        AS total_sps_h_cost6,
           sc.sps_h_cost7                                                        AS total_sps_h_cost7,
           sc.d_operations_cost                                                  AS total_d_operations_cost,
           sc.total_freight                                                      AS sc_total_freight,
           sc.qywl_cost3                                                         AS total_qywl_cost3,
           sc.sc_pack_cost                                                       AS total_pack_cost,
           qthc1.total_qt_h_cost1                                                AS total_qt_h_cost1,
           qthc1.total_sps_qt_h_cost1                                            AS total_sps_qt_h_cost1,
           qthc2.total_qt_h_cost2                                                AS total_qt_h_cost2,
           qthc2.total_sps_qt_h_cost2                                            AS total_sps_qt_h_cost2,
           sc.qt_h_cost                                                          AS total_qt_h_cost,
           sc.zht_h_cost                                                         AS total_zht_h_cost,
           sc.fzwysd_cost                                                        AS total_fzwysd_cost1,
           qc.fzwysd_cost2                                                       AS total_fzwysd_cost2,
           sc.qzht_qt_cost1                                                      AS total_qzht_qt_cost1,
           sc.qzht_qt_cost2                                                      AS total_qzht_qt_cost2,
           sc.qzht_qt_cost3                                                      AS total_qzht_qt_cost3,
           sc.qzht_qt_cost4                                                      AS total_qzht_qt_cost4,
           sc.sc_zcjz_cost                                                       AS sc_zcjz_cost,
           qc.qywl_cost1                                                         AS total_qywl_cost1,
           qc.qywl_cost2                                                         AS total_qywl_cost2,
           fts.ft1_5                                                             AS ft1_5_total,
           fts.sps_ft1_5                                                         AS sps_ft1_5_total,
           rc.raxwell_total_cost                                                 AS raxwell_total_cost,
           zc.total_zcjz_cost1,
           sc.sc_zcjz_cost - COALESCE(zc.total_zcjz_cost1, 0)                   AS zcjz_cost2
    FROM income_data id
             LEFT JOIN cost_data cd ON id.year_month = cd.year_month AND id.id = cd.id
             LEFT JOIN income_summary isum ON id.year_month = isum.year_month
             LEFT JOIN shangcai_cost sc ON id.year_month = sc.year_month
             LEFT JOIN quyuwuliu_cost qc ON id.year_month = qc.year_month
             LEFT JOIN raxwell_cost rc ON id.year_month = rc.year_month
             LEFT JOIN (SELECT year_month, SUM(zcjz_cost1) AS total_zcjz_cost1
                        FROM zcjz_cost1
                        GROUP BY year_month) zc ON id.year_month = zc.year_month
             LEFT JOIN (SELECT year_month,
                               SUM(ptfw_cost1)     AS total_ptfw_cost1,
                               SUM(sps_ptfw_cost1) AS total_sps_ptfw_cost1
                        FROM ptfw_cost1
                        GROUP BY year_month) pc1 ON id.year_month = pc1.year_month
             LEFT JOIN (SELECT year_month,
                               SUM(income)     AS total_distribution_income,
                               SUM(sps_income) AS total_sps_distribution_income
                        FROM distribution_income
                        GROUP BY year_month) di ON id.year_month = di.year_month
             LEFT JOIN (SELECT year_month,
                               SUM(ftyf_5)     AS ft1_5,
                               SUM(sps_ftyf_5) AS sps_ft1_5
                        FROM freight_total
                        GROUP BY year_month) fts ON id.year_month = fts.year_month
             LEFT JOIN (SELECT year_month,
                               SUM(qt_h_cost1)     AS total_qt_h_cost1,
                               SUM(sps_qt_h_cost1) AS total_sps_qt_h_cost1
                        FROM qt_h_cost1
                        GROUP BY year_month) qthc1 ON id.year_month = qthc1.year_month
             LEFT JOIN (SELECT year_month,
                               SUM(qt_h_cost2)     AS total_qt_h_cost2,
                               SUM(sps_qt_h_cost2) AS total_sps_qt_h_cost2
                        FROM qt_h_cost2
                        GROUP BY year_month) qthc2 ON id.year_month = qthc2.year_month
    GROUP BY id.year_month, id.id, id.dept_1, id.dept_2, id.brand_id, id.brand,
             id.supplier_code, id.supplier_name, id.responsible_person, id.responsible_dept,
             id.sku_code, id.product_name, id.company_name_alias, id.partner_company_id,
             id.actual_ordering_company, id.province_name, id.city_name, id.dept_group,
             id.is_ecological_business, id.traffic_source_type_desc, id.nonstopflag,
             id.income, id.direct_sales_income, id.non_direct_sales_income, cd.cost,
             isum.total_all_income, isum.total_all_zy_income, isum.total_all_sps_zy_income,
             isum.total_sps_all_income, isum.total_h1_income, isum.total_h2_income,
             isum.total_h3_income, isum.total_h4_income, isum.total_h5_income,
             isum.total_h6_income, isum.total_h7_income, isum.total_sps_h1_income,
             isum.total_sps_h2_income, isum.total_sps_h3_income, isum.total_sps_h4_income,
             isum.total_sps_h5_income, isum.total_sps_h6_income,
             isum.total_non_direct_income, isum.total_sps_non_direct_income,
             di.total_distribution_income, di.total_sps_distribution_income,
             pc1.total_ptfw_cost1, pc1.total_sps_ptfw_cost1,
             sc.h_cost1, sc.h_cost2, sc.h_cost3, sc.h_cost4, sc.h_cost5, sc.h_cost6,
             sc.h_cost7, sc.h_cost8, sc.sps_h_cost1, sc.sps_h_cost2, sc.sps_h_cost3,
             sc.sps_h_cost4, sc.sps_h_cost5, sc.sps_h_cost6, sc.sps_h_cost7,
             sc.d_operations_cost, sc.total_freight, sc.qywl_cost3, sc.sc_pack_cost,
             qthc1.total_qt_h_cost1, qthc1.total_sps_qt_h_cost1,
             qthc2.total_qt_h_cost2, qthc2.total_sps_qt_h_cost2,
             sc.qt_h_cost, sc.zht_h_cost, sc.fzwysd_cost, qc.fzwysd_cost2,
             sc.qzht_qt_cost1, sc.qzht_qt_cost2, sc.qzht_qt_cost3, sc.qzht_qt_cost4,
             sc.sc_zcjz_cost, qc.qywl_cost1, qc.qywl_cost2,
             fts.ft1_5, fts.sps_ft1_5, rc.raxwell_total_cost, zc.total_zcjz_cost1
)

INSERT OVERWRITE TABLE ehsy.ads_sc_finance_profit_analysis_202604_new_dept

SELECT CONCAT(SUBSTR(bk.year_month, 1, 4), '-', SUBSTR(bk.year_month, 5, 2), '-01') AS year_month,
       bk.id,
       bk.dept_1,
       bk.dept_2,
       bk.brand_id,
       bk.brand,
       bk.supplier_code,
       bk.supplier_name,
       bk.responsible_person,
       bk.responsible_dept,
       bk.sku_code,
       bk.product_name,
       bk.company_name_alias,
       bk.partner_company_id,
       bk.actual_ordering_company,
       bk.province_name,
       bk.city_name,
       bk.dept_group,
       bk.is_ecological_business,
       bk.traffic_source_type_desc,
       bk.nonstopflag,
       bk.income,
       bk.direct_sales_income,
       bk.non_direct_sales_income,
       bk.cost,
       bk.gross_profit,
       bk.gross_profit_margin,
       -- =====================================================================
       -- 9.1 产线组人员费用（h_cost）
       -- 【4月改动核心】：CASE WHEN 判断条件从 dept_group='旧组名'
       --   改为 dept_1 IN(对应一级产线枚举)，与 income_summary h1~h7 口径一致
       -- =====================================================================
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           -- 办公清洁部：办公、清洁、企业福礼
           WHEN bk.dept_1 IN ('办公', '清洁', '企业福礼') THEN ROUND(
                   (bk.income / NULLIF(bk.total_h1_income, 0)) * COALESCE(bk.total_h_cost1, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
           -- 物料搬运部：搬运、存储、工位、包材、建工材料
           WHEN bk.dept_1 IN ('搬运', '存储', '工位', '包材', '建工材料') THEN ROUND(
                   (bk.income / NULLIF(bk.total_h2_income, 0)) * COALESCE(bk.total_h_cost2, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
           -- 工具器具部：工具、工具耗材、磨具、刀具、量具、机床、焊接
           WHEN bk.dept_1 IN ('工具', '工具耗材', '磨具', '刀具', '量具', '机床', '焊接') THEN ROUND(
                   (bk.income / NULLIF(bk.total_h3_income, 0)) * COALESCE(bk.total_h_cost3, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
           -- 劳保安全部：劳保、消防、安全、紧急救护
           WHEN bk.dept_1 IN ('劳保', '消防', '安全', '紧急救护') THEN ROUND(
                   (bk.income / NULLIF(bk.total_h4_income, 0)) * COALESCE(bk.total_h_cost4, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
           -- 化工检测部：润滑、车间化学品、胶粘、实验室产品、工业检测
           WHEN bk.dept_1 IN ('润滑', '车间化学品', '胶粘', '实验室产品', '工业检测') THEN ROUND(
                   (bk.income / NULLIF(bk.total_h5_income, 0)) * COALESCE(bk.total_h_cost5, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
           -- 机械流体部：泵、管阀、密封、机械、皮带、轴承、液压、气动、紧固
           WHEN bk.dept_1 IN ('泵', '管阀', '密封', '机械', '皮带', '轴承', '液压', '气动', '紧固') THEN ROUND(
                   (bk.income / NULLIF(bk.total_h6_income, 0)) * COALESCE(bk.total_h_cost6, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
           -- 低压电气部：低压、工控、电工、制冷、暖通、照明
           WHEN bk.dept_1 IN ('低压', '工控', '电工', '制冷', '暖通', '照明') THEN ROUND(
                   (bk.income / NULLIF(bk.total_h7_income, 0)) * COALESCE(bk.total_h_cost7, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
           ELSE 0
           END                                                                      AS h_cost,
       -- 9.2 产线组人员费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   CASE
                       WHEN bk.dept_1 IN ('办公', '清洁', '企业福礼') THEN ROUND(
                               (bk.income / NULLIF(bk.total_h1_income, 0)) * COALESCE(bk.total_h_cost1, 0) +
                               (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
                       WHEN bk.dept_1 IN ('搬运', '存储', '工位', '包材', '建工材料') THEN ROUND(
                               (bk.income / NULLIF(bk.total_h2_income, 0)) * COALESCE(bk.total_h_cost2, 0) +
                               (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
                       WHEN bk.dept_1 IN ('工具', '工具耗材', '磨具', '刀具', '量具', '机床', '焊接') THEN ROUND(
                               (bk.income / NULLIF(bk.total_h3_income, 0)) * COALESCE(bk.total_h_cost3, 0) +
                               (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
                       WHEN bk.dept_1 IN ('劳保', '消防', '安全', '紧急救护') THEN ROUND(
                               (bk.income / NULLIF(bk.total_h4_income, 0)) * COALESCE(bk.total_h_cost4, 0) +
                               (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
                       WHEN bk.dept_1 IN ('润滑', '车间化学品', '胶粘', '实验室产品', '工业检测') THEN ROUND(
                               (bk.income / NULLIF(bk.total_h5_income, 0)) * COALESCE(bk.total_h_cost5, 0) +
                               (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
                       WHEN bk.dept_1 IN ('泵', '管阀', '密封', '机械', '皮带', '轴承', '液压', '气动', '紧固') THEN ROUND(
                               (bk.income / NULLIF(bk.total_h6_income, 0)) * COALESCE(bk.total_h_cost6, 0) +
                               (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
                       WHEN bk.dept_1 IN ('低压', '工控', '电工', '制冷', '暖通', '照明') THEN ROUND(
                               (bk.income / NULLIF(bk.total_h7_income, 0)) * COALESCE(bk.total_h_cost7, 0) +
                               (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_h_cost8, 0), 2)
                       ELSE 0
                       END / bk.income, 4
                ) END                                                               AS h_cost_margin,
       -- 9.3 SPS服务组人员费用（按responsible_dept，组织不变，逻辑与原版一致）
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           WHEN bk.responsible_dept = '供应商服务1组' THEN ROUND(
                   (bk.income / NULLIF(bk.total_sps_h1_income, 0)) * COALESCE(bk.total_sps_h_cost1, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
           WHEN bk.responsible_dept = '供应商服务2组' THEN ROUND(
                   (bk.income / NULLIF(bk.total_sps_h2_income, 0)) * COALESCE(bk.total_sps_h_cost2, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
           WHEN bk.responsible_dept = '供应商服务3组' THEN ROUND(
                   (bk.income / NULLIF(bk.total_sps_h3_income, 0)) * COALESCE(bk.total_sps_h_cost3, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
           WHEN bk.responsible_dept = '供应商服务4组' THEN ROUND(
                   (bk.income / NULLIF(bk.total_sps_h4_income, 0)) * COALESCE(bk.total_sps_h_cost4, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
           WHEN bk.responsible_dept = '供应商服务5组' THEN ROUND(
                   (bk.income / NULLIF(bk.total_sps_h5_income, 0)) * COALESCE(bk.total_sps_h_cost5, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
           WHEN bk.responsible_dept = 'VIP组' THEN ROUND(
                   (bk.income / NULLIF(bk.total_sps_h6_income, 0)) * COALESCE(bk.total_sps_h_cost6, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
           ELSE 0
           END                                                                      AS sps_h_cost,
       -- 9.4 SPS服务组人员费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   CASE
                       WHEN bk.responsible_dept = '供应商服务1组' THEN ROUND(
                               (bk.income / NULLIF(bk.total_sps_h1_income, 0)) * COALESCE(bk.total_sps_h_cost1, 0) +
                               (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
                       WHEN bk.responsible_dept = '供应商服务2组' THEN ROUND(
                               (bk.income / NULLIF(bk.total_sps_h2_income, 0)) * COALESCE(bk.total_sps_h_cost2, 0) +
                               (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
                       WHEN bk.responsible_dept = '供应商服务3组' THEN ROUND(
                               (bk.income / NULLIF(bk.total_sps_h3_income, 0)) * COALESCE(bk.total_sps_h_cost3, 0) +
                               (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
                       WHEN bk.responsible_dept = '供应商服务4组' THEN ROUND(
                               (bk.income / NULLIF(bk.total_sps_h4_income, 0)) * COALESCE(bk.total_sps_h_cost4, 0) +
                               (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
                       WHEN bk.responsible_dept = '供应商服务5组' THEN ROUND(
                               (bk.income / NULLIF(bk.total_sps_h5_income, 0)) * COALESCE(bk.total_sps_h_cost5, 0) +
                               (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
                       WHEN bk.responsible_dept = 'VIP组' THEN ROUND(
                               (bk.income / NULLIF(bk.total_sps_h6_income, 0)) * COALESCE(bk.total_sps_h_cost6, 0) +
                               (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_sps_h_cost7, 0), 2)
                       ELSE 0
                       END / bk.income, 4) END                                      AS sps_h_cost_margin,
       -- 9.5 产线组运营费用
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_d_operations_cost, 0), 2)
           END                                                                      AS d_operations,
       -- 9.6 产线组运营费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   ((bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_d_operations_cost, 0))
                       / bk.income, 4) END                                          AS d_opera_margin,
       -- 9.7 SPS服务组运营费用
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_d_operations_cost, 0), 2)
           END                                                                      AS sps_d_operations,
       -- 9.8 SPS服务组运营费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   ((bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_d_operations_cost, 0))
                       / bk.income, 4) END                                          AS sps_d_opera_margin,
       -- 9.9 产线组总物流运费
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   COALESCE(ft.ftyf_5, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * (bk.sc_total_freight - bk.ft1_5_total), 2
                ) END                                                               AS freight,
       -- 9.10 产线组物流费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   (COALESCE(ft.ftyf_5, 0) +
                    (bk.income / NULLIF(bk.total_all_income, 0)) * (bk.sc_total_freight - bk.ft1_5_total))
                       / bk.income, 4
                ) END                                                               AS freight_margin,
       -- 9.11 SPS服务组总物流运费
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   COALESCE(ft.sps_ftyf_5, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * (bk.sc_total_freight - bk.sps_ft1_5_total), 2
                ) END                                                               AS sps_freight,
       -- 9.12 SPS服务组物流费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   (COALESCE(ft.sps_ftyf_5, 0) +
                    (bk.income / NULLIF(bk.total_sps_all_income, 0)) * (bk.sc_total_freight - bk.sps_ft1_5_total))
                       / bk.income, 4
                ) END                                                               AS sps_freight_margin,
       -- 9.13 产线组仓储成本
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   (bk.non_direct_sales_income / NULLIF(bk.total_non_direct_income, 0)) *
                   COALESCE(bk.total_qywl_cost1, 0) +
                   (COALESCE(di.income, 0) / NULLIF(bk.total_distribution_income, 0)) *
                   COALESCE(bk.total_qywl_cost2, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_qywl_cost3, 0), 2
                ) END                                                               AS store_cost,
       -- 9.14 产线组仓储费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   ((bk.non_direct_sales_income / NULLIF(bk.total_non_direct_income, 0)) *
                    COALESCE(bk.total_qywl_cost1, 0) +
                    (COALESCE(di.income, 0) / NULLIF(bk.total_distribution_income, 0)) *
                    COALESCE(bk.total_qywl_cost2, 0) +
                    (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_qywl_cost3, 0))
                       / bk.income, 4
                ) END                                                               AS store_cost_margin,
       -- 9.15 SPS服务组仓储成本
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   (bk.non_direct_sales_income / NULLIF(bk.total_sps_non_direct_income, 0)) *
                   COALESCE(bk.total_qywl_cost1, 0) +
                   (COALESCE(di.income, 0) / NULLIF(bk.total_sps_distribution_income, 0)) *
                   COALESCE(bk.total_qywl_cost2, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_qywl_cost3, 0), 2
                ) END                                                               AS sps_store_cost,
       -- 9.16 SPS服务组仓储费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   ((bk.non_direct_sales_income / NULLIF(bk.total_sps_non_direct_income, 0)) *
                    COALESCE(bk.total_qywl_cost1, 0) +
                    (COALESCE(di.income, 0) / NULLIF(bk.total_sps_distribution_income, 0)) *
                    COALESCE(bk.total_qywl_cost2, 0) +
                    (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_qywl_cost3, 0))
                       / bk.income, 4
                ) END                                                               AS sps_store_cost_margin,
       -- 9.17 产线组包材成本
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND((bk.non_direct_sales_income / NULLIF(bk.total_non_direct_income, 0)) *
                      COALESCE(bk.total_pack_cost, 0), 2)
           END                                                                      AS pack_cost,
       -- 9.18 产线组包材费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND((bk.non_direct_sales_income / NULLIF(bk.total_non_direct_income, 0)) *
                      COALESCE(bk.total_pack_cost, 0) / bk.income, 4)
           END                                                                      AS pack_cost_margin,
       -- 9.19 SPS服务组包材成本
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND((bk.non_direct_sales_income / NULLIF(bk.total_sps_non_direct_income, 0)) *
                      COALESCE(bk.total_pack_cost, 0), 2)
           END                                                                      AS sps_pack_cost,
       -- 9.20 SPS服务组包材费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND((bk.non_direct_sales_income / NULLIF(bk.total_sps_non_direct_income, 0)) *
                      COALESCE(bk.total_pack_cost, 0) / bk.income, 4)
           END                                                                      AS sps_pack_cost_margin,
       -- 9.21 产线组平台服务成本
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   COALESCE(pcf1.ptfw_cost1, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) *
                   (COALESCE(pcf1_add.ptfw_cost1_all, 0) - COALESCE(bk.total_ptfw_cost1, 0)) +
                   COALESCE(pcf3.sum_share, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(pcf4.ptfw_cost4, 0), 2)
           END                                                                      AS ptfw_cost,
       -- 9.22 产线组平台服务费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   (COALESCE(pcf1.ptfw_cost1, 0) +
                    (bk.income / NULLIF(bk.total_all_income, 0)) *
                    (COALESCE(pcf1_add.ptfw_cost1_all, 0) - COALESCE(bk.total_ptfw_cost1, 0)) +
                    COALESCE(pcf3.sum_share, 0) +
                    (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(pcf4.ptfw_cost4, 0))
                       / bk.income, 4)
           END                                                                      AS ptfw_cost_margin,
       -- 9.23 SPS服务组平台服务成本
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   COALESCE(pcf1.sps_ptfw_cost1, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                   (COALESCE(pcf1_add.ptfw_cost1_all, 0) - COALESCE(bk.total_sps_ptfw_cost1, 0)) +
                   COALESCE(pcf3.sum_share, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(pcf4.ptfw_cost4, 0), 2)
           END                                                                      AS sps_ptfw_cost,
       -- 9.24 SPS服务组平台服务费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   (COALESCE(pcf1.sps_ptfw_cost1, 0) +
                    (bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                    (COALESCE(pcf1_add.ptfw_cost1_all, 0) - COALESCE(bk.total_sps_ptfw_cost1, 0)) +
                    COALESCE(pcf3.sum_share, 0) +
                    (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(pcf4.ptfw_cost4, 0))
                       / bk.income, 4)
           END                                                                      AS sps_ptfw_cost_margin,
       -- 9.25 产线组总资产减值损失
       CASE
           WHEN (is_ecological_business != '1' AND bk.income > 0 AND bk.sku_code IS NOT NULL)
               THEN ROUND(
                       COALESCE(zc.zcjz_cost1, 0) +
                       (bk.income / NULLIF(bk.total_all_zy_income, 0)) * COALESCE(bk.zcjz_cost2, 0), 2)
           ELSE 0 END                                                               AS zcjz_cost,
       -- 9.26 产线组资产减值损失率
       CASE
           WHEN (is_ecological_business != '1' AND bk.income > 0 AND bk.sku_code IS NOT NULL)
               THEN ROUND(
                       (COALESCE(zc.zcjz_cost1, 0) +
                        (bk.income / NULLIF(bk.total_all_zy_income, 0)) * COALESCE(bk.zcjz_cost2, 0))
                           / bk.income, 4)
           ELSE 0 END                                                               AS zcjz_cost_margin,
       -- 9.27 SPS服务组总资产减值损失
       CASE
           WHEN (is_ecological_business != '1' AND bk.income > 0 AND bk.supplier_name IS NOT NULL)
               THEN ROUND(
                       COALESCE(zc.zcjz_cost1, 0) +
                       (bk.income / NULLIF(bk.total_all_sps_zy_income, 0)) * COALESCE(bk.zcjz_cost2, 0), 2)
           ELSE 0 END                                                               AS sps_zcjz_cost,
       -- 9.28 SPS服务组资产减值损失率
       CASE
           WHEN (is_ecological_business != '1' AND bk.income > 0 AND bk.supplier_name IS NOT NULL)
               THEN ROUND(
                       (COALESCE(zc.zcjz_cost1, 0) +
                        (bk.income / NULLIF(bk.total_all_sps_zy_income, 0)) * COALESCE(bk.zcjz_cost2, 0))
                           / bk.income, 4)
           ELSE 0 END                                                               AS sps_zcjz_cost_margin,
       -- 9.29 产线组前台人员分摊费用
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   COALESCE(qt1.qt_h_cost1, 0) + COALESCE(qt2.qt_h_cost2, 0) +
                   (bk.income / NULLIF(bk.total_all_income, 0)) *
                   (bk.total_qt_h_cost - bk.total_qt_h_cost1 - bk.total_qt_h_cost2), 2)
           END                                                                      AS qt_h_cost,
       -- 9.30 产线组前台人员分摊费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   (COALESCE(qt1.qt_h_cost1, 0) + COALESCE(qt2.qt_h_cost2, 0) +
                    (bk.income / NULLIF(bk.total_all_income, 0)) *
                    (bk.total_qt_h_cost - bk.total_qt_h_cost1 - bk.total_qt_h_cost2))
                       / bk.income, 4)
           END                                                                      AS qt_h_cost_margin,
       -- 9.31 SPS服务组前台人员分摊费用
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   COALESCE(qt1.sps_qt_h_cost1, 0) + COALESCE(qt2.sps_qt_h_cost2, 0) +
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                   (bk.total_qt_h_cost - bk.total_sps_qt_h_cost1 - bk.total_sps_qt_h_cost2), 2)
           END                                                                      AS sps_qt_h_cost,
       -- 9.32 SPS服务组前台人员分摊费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   (COALESCE(qt1.sps_qt_h_cost1, 0) + COALESCE(qt2.sps_qt_h_cost2, 0) +
                    (bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                    (bk.total_qt_h_cost - bk.total_sps_qt_h_cost1 - bk.total_sps_qt_h_cost2))
                       / bk.income, 4)
           END                                                                      AS sps_qt_h_cost_margin,
       -- 9.33 产线组中后台人员分摊费用
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_zht_h_cost, 0), 2)
           END                                                                      AS zht_h_cost,
       -- 9.34 产线组中后台人员分摊费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   (bk.income / NULLIF(bk.total_all_income, 0)) * COALESCE(bk.total_zht_h_cost, 0)
                       / bk.income, 4)
           END                                                                      AS zht_h_cost_margin,
       -- 9.35 SPS服务组中后台人员分摊费用
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_zht_h_cost, 0), 2)
           END                                                                      AS sps_zht_h_cost,
       -- 9.36 SPS服务组中后台人员分摊费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) * COALESCE(bk.total_zht_h_cost, 0)
                       / bk.income, 4)
           END                                                                      AS sps_zht_h_cost_margin,
       -- 9.37 产线组房租物业水电成本
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_all_income, 0)) *
                      (COALESCE(bk.total_fzwysd_cost1, 0) + COALESCE(bk.total_fzwysd_cost2, 0)), 2)
           END                                                                      AS fzwysd_cost,
       -- 9.38 产线组房租物业水电费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_all_income, 0)) *
                      (COALESCE(bk.total_fzwysd_cost1, 0) + COALESCE(bk.total_fzwysd_cost2, 0))
                          / bk.income, 4)
           END                                                                      AS fzwysd_cost_margin,
       -- 9.39 SPS服务组房租物业水电成本
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                      (COALESCE(bk.total_fzwysd_cost1, 0) + COALESCE(bk.total_fzwysd_cost2, 0)), 2)
           END                                                                      AS sps_fzwysd_cost,
       -- 9.40 SPS服务组房租物业水电费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                      (COALESCE(bk.total_fzwysd_cost1, 0) + COALESCE(bk.total_fzwysd_cost2, 0))
                          / bk.income, 4)
           END                                                                      AS sps_fzwysd_cost_margin,
       -- 9.41 产线组前中后台其他费用
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_all_income, 0)) *
                      (COALESCE(bk.total_qzht_qt_cost1, 0) + COALESCE(bk.total_qzht_qt_cost2, 0) +
                       COALESCE(bk.total_qzht_qt_cost3, 0) + COALESCE(bk.total_qzht_qt_cost4, 0)), 2)
           END                                                                      AS qzht_qt_cost,
       -- 9.42 产线组前中后台其他费用率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_all_income, 0)) *
                      (COALESCE(bk.total_qzht_qt_cost1, 0) + COALESCE(bk.total_qzht_qt_cost2, 0) +
                       COALESCE(bk.total_qzht_qt_cost3, 0) + COALESCE(bk.total_qzht_qt_cost4, 0))
                          / bk.income, 4)
           END                                                                      AS qzht_qt_cost_margin,
       -- 9.43 SPS服务组前中后台其他费用
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                      (COALESCE(bk.total_qzht_qt_cost1, 0) + COALESCE(bk.total_qzht_qt_cost2, 0) +
                       COALESCE(bk.total_qzht_qt_cost3, 0) + COALESCE(bk.total_qzht_qt_cost4, 0)), 2)
           END                                                                      AS sps_qzht_qt_cost,
       -- 9.44 SPS服务组前中后台其他费用率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND((bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                      (COALESCE(bk.total_qzht_qt_cost1, 0) + COALESCE(bk.total_qzht_qt_cost2, 0) +
                       COALESCE(bk.total_qzht_qt_cost3, 0) + COALESCE(bk.total_qzht_qt_cost4, 0))
                          / bk.income, 4)
           END                                                                      AS sps_qzht_qt_cost_margin,
       -- 9.45 产线组其他费用（瑞氪维尔5%分摊）
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   (bk.income / NULLIF(bk.total_all_income, 0)) * (COALESCE(bk.raxwell_total_cost, 0) * 0.05), 2)
           END                                                                      AS raxwell_cost,
       -- 9.46 产线组其他费用费率
       CASE
           WHEN (bk.income <= 0 OR bk.sku_code IS NULL) THEN 0
           ELSE ROUND(
                   (bk.income / NULLIF(bk.total_all_income, 0)) * (COALESCE(bk.raxwell_total_cost, 0) * 0.05)
                       / bk.income, 4)
           END                                                                      AS raxwell_cost_margin,
       -- 9.47 SPS服务组其他费用
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                   (COALESCE(bk.raxwell_total_cost, 0) * 0.05), 2)
           END                                                                      AS sps_raxwell_cost,
       -- 9.48 SPS服务组其他费用费率
       CASE
           WHEN (bk.income <= 0 OR bk.supplier_name IS NULL) THEN 0
           ELSE ROUND(
                   (bk.income / NULLIF(bk.total_sps_all_income, 0)) *
                   (COALESCE(bk.raxwell_total_cost, 0) * 0.05) / bk.income, 4)
           END                                                                      AS sps_raxwell_cost_margin
FROM base_kpi bk
         LEFT JOIN freight_total ft ON bk.year_month = ft.year_month AND bk.id = ft.id
         LEFT JOIN distribution_income di ON bk.year_month = di.year_month AND bk.id = di.id
         LEFT JOIN ptfw_cost1 pcf1 ON bk.year_month = pcf1.year_month AND bk.id = pcf1.id
         LEFT JOIN ptfw1_add_summary pcf1_add ON bk.year_month = pcf1_add.year_month
         LEFT JOIN ptfw_cost3 pcf3 ON bk.year_month = pcf3.year_month AND bk.id = pcf3.id
         LEFT JOIN ptfw_cost4 pcf4 ON bk.year_month = pcf4.year_month
         LEFT JOIN zcjz_cost1 zc ON bk.year_month = zc.year_month AND bk.id = zc.id
         LEFT JOIN qt_h_cost1 qt1 ON bk.year_month = qt1.year_month AND bk.id = qt1.id
         LEFT JOIN qt_h_cost2 qt2 ON bk.year_month = qt2.year_month AND bk.id = qt2.id;
