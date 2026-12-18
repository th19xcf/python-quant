# config 配置说明

JSON 配置不支持注释，且加载器对未知字段直接报错（见下），故字段级说明统一写在本文件。

## `portfolio_risk_limits.json`（组合风险限额）

加载入口：`src/risk/portfolio_limits.py::load_portfolio_risk_limits`（`json.loads`，无注释支持）；
构造入口：`PortfolioRiskLimits.from_mapping`，**出现未知字段直接抛错**，因此不能在 JSON 里加 `_comment` 之类的注释键。

### `include_industry` / `include_liquidity`（开关，不是阈值）

- 现值：两者均为 `true`（2026-12-18 第二轮起，`enabled=true, shadow=true` 影子期全量装配；此前为复现 `组合限额_gross_exposure_A_B_2026-12-18.md` 的 B 臂曾置 `false`）。
- 影子期例外：`include_liquidity=true` 且 `shadow=true` 时，`max_order_volume_ratio` / `max_adv_participation` 改装配只记账子类（`src/risk/portfolio_limits.py::_ShadowableOrderVolumeRatio` / `_ShadowableAdvParticipation`），不拦截订单；`shadow=false` 的真开限额仍装配原类、保持硬拦截。
- 语义：只有对应开关为 `true` 时，`build_rules` 才装配该组规则。开关为 `false` 时下列阈值**完全不参与判定**，改它们不会有任何效果：
  - `include_industry` 管：`max_industry_weight`、`max_industry_hhi`（行业集中度）。
  - `include_liquidity` 管：`max_order_volume_ratio`、`max_adv_participation`、`adv_window`（流动性/成交占比）。
- 如何识别「白调」：改了阈值后，`result['portfolio_risk_limits']` 的 `shadow_by_rule` 或拒单统计里该规则计数仍为 0。
- 正确顺序：先把对应 `include_*` 翻为 `true` → 跑影子（`enabled=true, shadow=true`）确认该类规则出现触发计数 → 再做 A/B。
- 坑位编号：`config/known_pitfalls.md` KP-09；状态与恢复步骤：`docs/evidence/20261218/组合限额启用记录_2026-12-18.md` §7。
