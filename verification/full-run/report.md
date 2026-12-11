# tsstore 自测报告

- 生成时间: 2026-12-11T01:14:52+0000
- 模式: spawn (本地拉起二进制)
- 用例: 8/8 通过

## 关键资源测量

- `stability_stream_points`: 20000
- `concurrency_points`: 160000
- `big_init_points`: 160000
- `big_upgrade_point_versions`: 600000
- `big_erase_range`: 40000-160000
- `big_rewrite_points`: 10001
- `volume_open_MiB`: 5.611
- `volume_closed_MiB`: 1.338
- `rss_open_MiB`: 48.67
- `rss_closed_MiB`: 48.4
- `big_scenario_seconds`: 23.4

## 逐例结果

| 套件 | 用例 | 结果 | 耗时 ms |
|---|---|---|---|
| contract | validation-idempotency-conflicts | ✅ | 43 |
| semantics | version-erase-buckets | ✅ | 27 |
| stability | snapshot-stream-immune-to-mutation-compaction | ✅ | 2076 |
| concurrency | 16-workers-interleaved-orders-with-compaction | ✅ | 2078 |
| big_scenario | 160k-load-upgrade-erase-rewrite-volume-rss | ✅ | 23435 |
| chaos | torn-wal-tail-powerloss-recovery | ✅ | 830 |
| chaos | interleaved-orders-kill-halfwrite-atomicity | ✅ | 8281 |
| chaos | compaction-interrupted-restart-recovery | ✅ | 5152 |