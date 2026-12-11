# tsstore 自测报告

- 生成时间: 2026-12-11T01:21:35+0000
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
- `rss_open_MiB`: 48.45
- `rss_closed_MiB`: 47.3
- `big_scenario_seconds`: 29.2

## 逐例结果

| 套件 | 用例 | 结果 | 耗时 ms |
|---|---|---|---|
| contract | validation-idempotency-conflicts | ✅ | 45 |
| semantics | version-erase-buckets | ✅ | 32 |
| stability | snapshot-stream-immune-to-mutation-compaction | ✅ | 2400 |
| concurrency | 16-workers-interleaved-orders-with-compaction | ✅ | 2312 |
| big_scenario | 160k-load-upgrade-erase-rewrite-volume-rss | ✅ | 29271 |
| chaos | torn-wal-tail-powerloss-recovery | ✅ | 840 |
| chaos | interleaved-orders-kill-halfwrite-atomicity | ✅ | 8752 |
| chaos | compaction-interrupted-restart-recovery | ✅ | 5177 |