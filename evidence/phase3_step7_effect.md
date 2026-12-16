
## dev (keep 5 snapshots + tags, orphan age 1 day, 0:00:00; 4 CPU / 6 GB)

| table | snapshots | current data files | data files (all snapshots) | manifests | files on disk | MB on disk | unreferenced | orphans deleted | compacted (files in -> out) | data + tags unchanged |
|---|---|---|---|---|---|---|---|---|---|---|
| corrections_applied | 10 -> 5 | 4 -> 1 | 24 -> 9 | 1 -> 1 | 58 -> 36 | 0.4 -> 0.3 | 0 -> 0 | 0 | 4 -> 1 | True ['main'] |
| events | 10 -> 5 | 24 -> 24 | 102 -> 27 | 7 -> 1 | 143 -> 57 | 172.9 -> 46.4 | 0 -> 0 | 0 | 0 -> 0 | True ['main'] |
| order_lines | 21 -> 6 | 24 -> 24 | 228 -> 30 | 7 -> 1 | 323 -> 81 | 24.6 -> 3.8 | 0 -> 0 | 0 | 0 -> 0 | True ['before_corrections', 'main'] |
| products | 5 -> 5 | 1 -> 1 | 5 -> 4 | 2 -> 1 | 26 -> 27 | 0.2 -> 0.2 | 0 -> 0 | 0 | 0 -> 0 | True ['main'] |
| promo_performance | 10 -> 5 | 4 -> 1 | 40 -> 13 | 2 -> 1 | 86 -> 47 | 1.6 -> 1.2 | 0 -> 0 | 0 | 4 -> 1 | True ['main'] |
| promo_windows | 10 -> 5 | 1 -> 1 | 10 -> 4 | 2 -> 1 | 51 -> 32 | 0.6 -> 0.4 | 0 -> 0 | 0 | 0 -> 0 | True ['main'] |
| promotions | 5 -> 5 | 1 -> 1 | 5 -> 4 | 2 -> 1 | 26 -> 27 | 0.2 -> 0.2 | 0 -> 0 | 0 | 0 -> 0 | True ['main'] |
| reconciliation | 16 -> 5 | 53 -> 1 | 53 -> 54 | 16 -> 1 | 106 -> 117 | 0.7 -> 0.8 | 0 -> 0 | 0 | 53 -> 1 | True ['main'] |
| rejects | 68 -> 5 | 4 -> 3 | 21 -> 5 | 4 -> 1 | 198 -> 92 | 6.1 -> 3.7 | 0 -> 0 | 0 | 2 -> 1 | True ['main'] |

Total on disk: 1017 -> 516 files, 207.2 -> 56.9 MB (-150.3 MB)

## history (keep 5 snapshots + tags, orphan age 1 day, 0:00:00; 4 CPU / 6 GB)

| table | snapshots | current data files | data files (all snapshots) | manifests | files on disk | MB on disk | unreferenced | orphans deleted | compacted (files in -> out) | data + tags unchanged |
|---|---|---|---|---|---|---|---|---|---|---|
| corrections_applied | 6 -> 5 | 4 -> 1 | 12 -> 9 | 1 -> 1 | 31 -> 31 | 0.2 -> 0.2 | 0 -> 0 | 0 | 4 -> 1 | True ['main'] |
| events | 4 -> 5 | 33 -> 24 | 68 -> 42 | 3 -> 1 | 85 -> 65 | 4,879.9 -> 3,358.8 | 0 -> 0 | 0 | 16 -> 7 | True ['main'] |
| order_lines | 8 -> 6 | 24 -> 24 | 77 -> 28 | 3 -> 1 | 113 -> 60 | 371.8 -> 136.9 | 0 -> 0 | 0 | 0 -> 0 | True ['before_corrections', 'main'] |
| products | 2 -> 3 | 1 -> 1 | 2 -> 2 | 2 -> 1 | 11 -> 14 | 0.1 -> 0.1 | 0 -> 0 | 0 | 0 -> 0 | True ['main'] |
| promo_performance | 5 -> 5 | 4 -> 1 | 20 -> 13 | 2 -> 1 | 46 -> 42 | 0.8 -> 0.9 | 0 -> 0 | 0 | 4 -> 1 | True ['main'] |
| promo_windows | 5 -> 5 | 1 -> 1 | 5 -> 4 | 2 -> 1 | 26 -> 27 | 0.3 -> 0.3 | 0 -> 0 | 0 | 0 -> 0 | True ['main'] |
| promotions | 2 -> 3 | 1 -> 1 | 2 -> 2 | 2 -> 1 | 11 -> 14 | 0.1 -> 0.1 | 0 -> 0 | 0 | 0 -> 0 | True ['main'] |
| reconciliation | 6 -> 5 | 20 -> 1 | 20 -> 21 | 6 -> 1 | 43 -> 54 | 0.2 -> 0.3 | 0 -> 0 | 0 | 20 -> 1 | True ['main'] |
| rejects | 26 -> 5 | 5 -> 4 | 11 -> 7 | 4 -> 1 | 80 -> 54 | 60.1 -> 36.6 | 0 -> 0 | 0 | 2 -> 1 | True ['main'] |

Total on disk: 446 -> 361 files, 5,313.6 -> 3,534.2 MB (-1,779.4 MB)
