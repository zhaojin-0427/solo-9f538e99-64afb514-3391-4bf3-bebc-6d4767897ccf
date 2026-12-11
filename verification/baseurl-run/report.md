# tsstore 自测报告

- 生成时间: 2026-12-11T01:16:37+0000
- 模式: base-url (`http://127.0.0.1:18080`)
- 用例: 6/6 通过

## 关键资源测量

- `stability_stream_points`: 20000
- `big_init_points`: 160000
- `big_upgrade_point_versions`: 600000
- `big_erase_range`: 40000-160000
- `big_rewrite_points`: 10001
- `volume_open_MiB`: 6.681
- `volume_closed_MiB`: 1.874
- `rss_open_MiB`: 48.14
- `rss_closed_MiB`: 48.26
- `big_scenario_seconds`: 26.3
- `concurrency_points`: 160000

## 逐例结果

| 套件 | 用例 | 结果 | 耗时 ms |
|---|---|---|---|
| contract | validation-idempotency-conflicts | ✅ | 26 |
| semantics | version-erase-buckets | ✅ | 21 |
| stability | snapshot-stream-immune-to-mutation-compaction | ✅ | 2162 |
| big_scenario | 160k-load-upgrade-erase-rewrite-volume-rss | ✅ | 26333 |
| concurrency | 16-workers-interleaved-orders-with-compaction | ✅ | 4608 |
| chaos | skipped-in-base-url-mode | ✅ | 0 |