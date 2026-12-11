# 验证结果索引

本目录留存 tsstore 交付物的自测证据。自测脚本为 [`../scripts/selftest.py`](../scripts/selftest.py)
（Python 3 标准库，无需第三方依赖），复现方式见 [`../README.md`](../README.md#6-复现实验)。

## 最近一次完整验收：`last-run/`（由 `scripts/run_checks.sh` 构建并运行）

- `last-run/report.md` — 人类可读逐例报告
- `last-run/summary.json` — 机器可读汇总（通过数、耗时、资源测量、逐例状态）
- `last-run/cases/*.json` — 每个用例的全部检查项、请求结论与错误堆栈

覆盖 8 个用例 / 188 项检查：

| 套件 | 用例 | 检查数 |
|---|---|---|
| contract | validation-idempotency-conflicts（422/409/404/幂等/原子回滚） | 33 |
| semantics | version-erase-buckets（版本取胜、闭区间抹除、抹后重写、精确大整数和） | 17 |
| stability | snapshot-stream-immune-to-mutation-compaction（流式一致性） | 17 |
| concurrency | 16 线程交错订单 + 并发压实 | 5 |
| big_scenario | 16 万初载 + 12 万×5 升版 + 抹 4万–16万 + 版1 重写 10万–11万 + 双态/分桶/卷限/RSS | 89 |
| chaos | torn-wal-tail-powerloss-recovery（SIGKILL + 伪造半帧 + 重复恢复） | 14 |
| chaos | interleaved-orders-kill-halfwrite-atomicity（3 轮杀进程，全有或全无） | 30 |
| chaos | compaction-interrupted-restart-recovery（3 轮压实途中 SIGKILL） | 39 |

## 其他运行

- `full-run/` — 同一套完整 8 用例的一次独立运行（8/8 通过），其 `summary.json`
  记录了隔离实例下的资源实测：快照开放压实卷占 **5.611 MiB**（限 10 MiB）、
  关快照后 **1.338 MiB**（限 3 MiB）、进程 RSS **≈48 MiB**（限 64 MiB）。
- `baseurl-run/` — 以 `--base-url` 对一个按容器方式（环境变量 + 8080/8000 双监听）
  启动的外部服务运行全部非崩溃用例（6/6 通过，chaos 按设计跳过）；
  共享进程叠加其他套件数据后卷占 6.681 / 1.874 MiB，仍达标。

> 说明：各运行目录下的 `servers/` 临时实例数据与日志在归档时已清理；
> 逐例 JSON 与报告包含全部断言结果。需要重新生成时执行
> `scripts/run_checks.sh --output-dir verification/last-run`。
