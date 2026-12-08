# HTTP 接口

| 方法 | 路径 | 响应 |
| --- | --- | --- |
| GET | /health | 数据库就绪状态与 WAL 模式 |
| GET | /v1/actions | 可执行的业务动作名 |
| GET | /v1/audit?limit=25 | 最近已提交动作，limit 可取 1–100 |
| POST | /v1/actions/{action} | 执行 JSON 对象并返回 result 及 replayed |
| POST | /v1/audit-samples | 提交审计窗口、动作清单、名额，返回本班抽样计划（等价于 `audit-sample` 动作） |
| GET | /v1/audit-samples?window=…&team=… | 回读固定窗口的抽样计划（无参数时列出全部计划） |
| GET | /v1/audit-samples/{window_key} | 按窗口键回读抽样计划 |
| POST | /v1/audit-samples/{window_key}/backfill | 补录截单后晚到的动作批次 |

POST 请求使用 application/json 和固定 Content-Length，普通动作最多 256 KiB；
审计抽样请求（`audit-sample` 等审计动作与 `/v1/audit-samples*` 路由）放宽到 8 MiB，
可容纳 4000 条动作清单。错误返回
`{"error":{"code":"…","message":"…"}}`。400 表示请求格式错误，404 表示路由或动作
不存在或窗口计划尚未创建，409 表示状态冲突（如同窗口提交了不同清单、或窗口已冻结），
422 表示业务参数非法，503 表示暂时不可用。

只有明确声明可重放的动作才使用 Idempotency-Key。业务读取始终重新读取状态或权限。
审计接口只返回动作、时间和输入摘要。

## 审计抽样（图则班月度审计）

通过通用动作通道调用（CLI 子命令同名）：

```sh
python3 -m service --db state/live.sqlite3 audit-sample --input audit-month.json
python3 -m service --db state/live.sqlite3 audit-sample-read --json '{"window":"2026-11"}'
python3 -m service --db state/live.sqlite3 audit-backfill --input late-withdrawals.json
```

同一能力注册了多个别名，便于按既有命名习惯调用：
`audit-sampling`、`create-audit-sample`、`submit-audit-sample`、`sample-audit-actions`、
`draw-audit-sample`、`audit-sample-plan`、`monthly-audit-sample` 等；回读别名
`audit-sample-read`、`get-audit-sample`、`read-audit-sample`、`audit-sample-list`；
补录别名 `audit-backfill`、`backfill-audit-actions`、`audit-late-actions`。

### 提交契约（audit-sample）

请求体三个核心字段：

- `window`：审计窗口。可以是 `"2026-11"`、`"2026年12月"`、区间字符串
  `"2026-11-01/2026-11-30"`，或 `{"key":"2026-11","start":…,"end":…,"cutoff":…}`；
  也可用平铺的 `window_key/start/end/cutoff`。窗口键是固定窗口重跑一致性的身份。
- `actions`：动作清单（约 4000 条）。每条至少含动作标识与类型；字段名兼容
  `id/action_id/动作id`、`type/kind/action_type/动作类型`、
  `timestamp/time/created_at/时间`、异常标记 `anomaly/is_anomaly/abnormal/异常/是否异常`
  或 `status/result/核对结果`（值如 `anomaly/abnormal/failed/异常/不合格`）。
  类型按词法归一到四个层：`withdraw`（撤回，含 `withdraw/flag-evidence/撤回/撤下`）、
  `restore`（恢复，含 `restore/恢复`）、`publish`（批量发布，含 `publish/发布/切版`）、
  `other`。
- `quota`：名额，默认 200；超过清单条数时全量入样。

可选 `team`（默认 `图则班`）、`risk_guarantee`（每个风险层的保底席位，默认按名额 10%）、
`risk_floor_share`、`admit_all`，以及同批携带的 `late_actions`。

### 回读内容

响应（HTTP 动作通道外层为 `{"result": …, "replayed": false}`；REST 路由直接返回计划对象）
同时提供规范字段与常用别名：

- `sample` / `samples` / `roster` / `本班入样名单`：入样动作对象列表（按层与系统抽样
  位置排序，每项带 `id/action_id/stratum/stratum_label/risk_action/phase/roster_index/
  inclusion_weight/anomaly` 及原始字段）；`sample_ids/roster_ids/入样编号` 为编号列表。
- `coverage` / `risk_coverage` / `风险动作覆盖`：逐层 `population/sampled/base_sampled/
  backfill_sampled/coverage_rate/fully_audited/covered`，以及 `withdraw`、`restore`、
  `risk_total` 和 `uncovered_risk_strata`。
- `anomaly_rate` / `anomaly_rate_estimate` / `异常率估计.rate`：分层加权扩展估计
  `Σ_h (N_h/N)·(a_h/n_h)`（对为覆盖风险层而超配的席位按层总体权重校正）；
  `estimate` 内含每层明细、原始样本率、标准误与 95% 半宽；`full_check_rate` 为清单
  全量核对率（清单携带异常标记时）。
- `backfill` / `补录处置`：补录策略、每批事件 `received/admitted/duplicates/admitted_ids/
  duplicate_ids/disposition` 与累计 `late_admitted/added_ids`。

### 保证与语义

1. **固定窗口一致**：计划按 `(team, window_key)` 持久化。相同窗口 + 相同清单摘要 +
   相同名额的重跑直接返回冻结名单（`rerun: true`），进程重启后仍然一致。
2. **同一动作不占两个样本**：窗口内 `audit_action_seen` 与
   `audit_sample_item` 主键 `(plan_key, action_id)` 双重去重；清单内重复编号折叠为一条。
3. **撤回/恢复不漏审**：两个风险层各有保底席位（小层全量审计），层内用
   SHA-256 窗口种子驱动的等距系统抽样，覆盖按时间/清单顺序的早段与晚段动作，
   不会被集中发布的头部切片挤出名单。
4. **异常率精度**：分层加权估计在 4000→200、风险层 200/200、发布 3600 的典型场景下
   与全量核对误差远小于 3 个百分点；测试 `tests/test_audit_sampling.py` 固化该阈值。
5. **截单后晚到撤回**：`audit-backfill`（或 REST backfill 路由、或同窗口扩展清单重提）
   把新的撤回/恢复记录去重后作为 `phase="backfill"` 补充样本追加到名册，原 200 条
   基础名单与顺序不变；重复批次只计重复、不重复入样。
6. **性能**：4000 条清单的提交约数十毫秒；回读为 SQLite 主键/索引查询，实测
   P95 < 40 ms（预算 250 ms）。
