# yangyang-estate-plot-restriction-index

公墓迁葬施工地块封闭范围进入服务后，由公墓迁葬施工边界索引切版流程输出带地块更正链的现场通行图则版本。 业务对象、数据边界和运维流程见[业务说明](DOMAIN.md)。

## 本地运行

```sh
python3 --version
python3 -m unittest
python3 -m service actions
python3 -m service --db state/demo.sqlite3 demo
python3 -m service --db state/demo.sqlite3 audit
python3 -m service --db state/demo.sqlite3 snapshot state/demo-backup.sqlite3
python3 -m service inspect-snapshot state/demo-backup.sqlite3
python3 -m service --db state/live.sqlite3 serve
python3 examples/audit_sampling_demo.py
```

图则班月度审计抽样由 `audit-sample` 动作提供（CLI 子命令与 `POST /v1/actions/audit-sample`、
`POST /v1/audit-samples` 等价，另有 `audit-sample-read` 回读与 `audit-backfill` 补录）。
提交审计窗口、约 4000 条动作清单和名额（默认 200）后，返回本班固定入样名单、撤回/恢复
风险层覆盖、分层加权异常率估计与晚到记录补录处置。固定窗口重跑名单一致；同一动作不重复
入样；撤回、恢复各有保底席位且小层全量审计；异常率估计与全量核对误差不超过 3 个百分点；
截单后晚到的撤回记录经补录进入名册且不改动基础名单。详见 [HTTP 接口](docs/API.md)的
“审计抽样”一节与 `tests/test_audit_sampling.py`。

使用 Python 3.11.2。已有 pytest 的环境也可以运行 `pytest -q`。`demo` 读取 `fixtures/demo.json` 并校验每一步的响应。首次演示使用新的 SQLite 路径，下一次完整演示可换一个路径。每个业务动作都是 CLI 子命令，可用 `--input` 接收 JSON 文件或标准输入。`snapshot` 如遇同名目标会返回结构化冲突，`inspect-snapshot --sha256` 可核对预期摘要。

## 容器运行

```sh
docker compose up -d --build --wait
docker compose exec api python3 -m service demo
docker compose exec api python3 -m service audit
curl -fsS http://127.0.0.1:19804/health
docker compose down
```

Compose 默认绑定本机端口 19804，可用 `API_PORT` 覆盖。`SEARCH_DB` 指定本地 SQLite 路径，容器默认使用 `/data/service.sqlite3`。`docker compose down` 保留命名卷。容器内 CLI 和 HTTP 共享该卷。新库演示前可用 `docker compose exec api python3 -m service --db /data/second-demo.sqlite3 demo` 显式选择另一份数据库。

## 目录结构

```text
service/             业务服务包
  __main__.py       运行 python3 -m service 的入口
  cli.py            argparse 子命令及 JSON 输入
  application.py    事务分发、重试回执和审计记录
  http_api.py       ThreadingHTTPServer 接口与错误响应
  storage.py        建表、SQLite WAL 和事务管理
  maintenance.py   SQLite 快照与摘要校验命令
  snapshot.py      复制已提交状态并原子发布备份文件
  snapshot_report.py  备份完整性、摘要与表行数
  domain/           持久化业务状态、约束和计算
    decisions.py       Capture the operator's observed result and safely replay current evidence.
    journal.py         Prepare evidence packets and append immutable publication events.
    postings.py        Build structured posting keys incrementally from admitted evidence mutations.
    semantics.py       Check topological access effects of cemetery work boundaries on route segments.
    withdrawals.py     Maintain corrective incident overlays separately from immutable releases.
    audit_sampling.py   Monthly stratified audit sampling, risk coverage, rate estimate and late backfill.
    workflow.py        Wire publication, operator review and online evidence retrieval.
tests/               领域规则、持久化、HTTP 与 CLI 的回归测试
fixtures/            演示步骤及可复用业务示例输入
docs/                API、运维与业务操作步骤
examples/            可执行的 HTTP 请求样例
Dockerfile           Python 3.11.2 slim 镜像构建
compose.yaml         本机 API 服务、健康检查和 SQLite 命名卷
requirements.txt     依赖清单
pyproject.toml       Python 版本及项目元数据
Makefile             test、demo 和 run 快捷命令
```

## 操作资料

- [HTTP 接口](docs/API.md)与[HTTP 示例请求](examples/actions.http)
- [审计抽样请求示例](examples/audit-sampling.http)与[4000 条场景复现脚本](examples/audit_sampling_demo.py)
- [端到端演示](docs/SCENARIO.md)
- [备份与恢复](docs/OPERATIONS.md)
