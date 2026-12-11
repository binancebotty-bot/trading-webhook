# Graph Report - trading-webhook  (2026-12-11)

## Corpus Check
- cluster-only mode — file stats not available

## Summary
- 165 nodes · 417 edges · 11 communities (4 shown, 7 thin omitted)
- Extraction: 100% EXTRACTED · 0% INFERRED · 0% AMBIGUOUS · INFERRED: 1 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `6d733446`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- Community 0
- Community 1
- Community 2
- Community 3
- Community 4
- Community 5
- Community 6
- Community 7
- Community 8
- Community 9
- Community 10

## God Nodes (most connected - your core abstractions)
1. `WalletListenerEngine` - 54 edges
2. `fetch_all_fills()` - 11 edges
3. `d()` - 11 edges
4. `process()` - 10 edges
5. `post()` - 8 edges
6. `signed_qty_for_side()` - 8 edges
7. `load_wallets_from_csv()` - 8 edges
8. `main()` - 7 edges
9. `main()` - 6 edges
10. `load_progress()` - 6 edges

## Surprising Connections (you probably didn't know these)
- `post()` --calls--> `aiohttp`  [EXTRACTED]
  2hl_Stage1_Filter.py →   _Bridges community 2 → community 0_
- `d()` --references--> `Any`  [EXTRACTED]
  wallet_listener_ws_v1.py →   _Bridges community 6 → community 5_
- `d()` --references--> `Decimal`  [EXTRACTED]
  wallet_listener_ws_v1.py →   _Bridges community 6 → community 3_
- `load_wallets_from_csv()` --calls--> `d()`  [EXTRACTED]
  wallet_listener_ws_v1.py → wallet_listener_ws_v1.py  _Bridges community 6 → community 1_
- `build_event_id()` --references--> `Any`  [EXTRACTED]
  wallet_listener_ws_v1.py →   _Bridges community 5 → community 10_

## Import Cycles
- None detected.

## Communities (11 total, 7 thin omitted)

### Community 0 - "Community 0"
Cohesion: 0.14
Nodes (28): append_all_trades(), append_summary(), atomic_write_json(), cheap_wallet_check(), clear_wallet_progress(), compute_kpis(), ensure_output_dir(), fetch_all_fills() (+20 more)

### Community 1 - "Community 1"
Cohesion: 0.10
Nodes (9): chunk_wallets(), handle_signal(), is_valid_wallet(), load_wallets_from_csv(), main(), normalize_wallets(), PositionState, setup_logging() (+1 more)

### Community 2 - "Community 2"
Cohesion: 0.20
Nodes (16): analyse_fills(), append_result(), load_existing_wallets(), load_wallets(), main(), bound_process(), post(), process_wallet() (+8 more)

### Community 7 - "Community 7"
Cohesion: 0.40
Nodes (8): append_csv(), get_coins(), init_csv(), load_existing_wallets(), main(), poll_worker(), post(), stream_worker()

## Knowledge Gaps
- **7 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `WalletListenerEngine` connect `Community 4` to `Community 1`, `Community 3`, `Community 5`, `Community 6`, `Community 9`, `Community 10`?**
  _High betweenness centrality (0.403) - this node is a cross-community bridge._
- **Should `Community 0` be split into smaller, more focused modules?**
  _Cohesion score 0.13513513513513514 - nodes in this community are weakly interconnected._
- **Why does `d()` connect `Community 6` to `Community 1`, `Community 10`, `Community 3`, `Community 5`?**
  _High betweenness centrality (0.018) - this node is a cross-community bridge._
- **Should `Community 1` be split into smaller, more focused modules?**
  _Cohesion score 0.09538461538461539 - nodes in this community are weakly interconnected._
- **Why does `now_ms()` connect `Community 10` to `Community 1`, `Community 5`, `Community 6`?**
  _High betweenness centrality (0.014) - this node is a cross-community bridge._