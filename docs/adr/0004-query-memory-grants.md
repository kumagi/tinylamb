# クエリへのメモリ付与と演算子予算

Status: accepted（2026-11-16 決定、2026-11-17 P1/P3 実装済み: `common/query_grant.*`；なお項目 10 のプランナ予算は `plan/*_plan.hpp` に 64 MiB 既定定数が残存）
決定者: ユーザーの委任による Claude の判断
関連: [`ooca-v2.md`](../../ooca-v2.md) §1.4、§4 D2、[ADR 0003](0003-memory-budget-thresholds.md)、
[`TODO.md`](../../TODO.md) S2 / S10

## 背景

- `QueryMemoryBudget` はプロセス全体で 1 つの残量を全クエリ・全演算子が取り合う。
  後から動き出した演算子は残量が無く、最初からスピルする。
- 演算子の予算は固定値で決まっている箇所がある（`GroupedAggregate` の既定は 64 MiB、
  HashJoin のスピル分割数は 16 と 32、Window は 8）。同時に動く演算子の数は反映されない。
- 元の設計（`ooca.md`）は `B_op = floor(M_query / B_cnt)` としたが、同時に走るクエリ数を
  考えておらず、`M_query` が未定義で、動作に必要な最小量も決めていなかった。

## 決定

### クエリへの付与

1. 入力を溜めるシンクを持つクエリは、開始時に `query` プールから付与 `G_q` を受け取る。
2. 足りなければ待つ。時間切れで `kMemoryLimitExceeded`（[ADR 0012](0012-memory-limit-error-code.md)）。
   これが同時実行数の入場制御になる。
3. 点検索のように入力を溜めるシンクを持たないクエリは、付与を取らずに走る。待ち行列にも並ばない。
4. `TINYLAMB_QUERY_MEMORY_BYTES` は legacy 経路だけでなく Pipeline/OOC 経路の `G_q` にも上限として効く
   （`PipelineGrantRequestBytes` が `QueryMemoryCoordinator::Global().MaxGrantFromEnv()` で要求を天井し、
   さらに `query` プールの上限でクランプされる。`0` は上限なしセンチネル）。
   - **付与取得時の事前 `kColumnar` 回収（`AcquireGrant`）**:
     (a) まず回収なしで `TryReserveGrantBytes(capped_max, false)` を試し、
     (b) 残る `GrantReserveHeadroom()` が `max(probe_floor, capped_max / 2)` 以上なら
     `kColumnar` キャッシュを追い出さずにそのまま採用する。
     (c) 空きが `max(probe_floor, capped_max / 2)` 未満の逼迫時のみ
     `TryReserveGrantBytes(capped_max, true)` でテーブルキャッシュのみを回収し、
     残る `GrantReserveHeadroom() >= probe_floor` を丸ごと採用、次に半減プローブ、
     それでも足りない場合のみ 1 ラウンドにつき 1 回 `TryReserveGrantBytesWithReclaim` の全段回収を行う。
   - **実行中成長（`TryGrow`）**: `UnderMemoryPressure()` による一律打ち切りを廃止し、
     `SpillRequested()` と注入故障チェックを維持したまま `TryReserveReclaimingColumnar` で `kColumnar` のみ回収して成長する
     （`kCodegen` / `kSpillableQuery` は呼ばない）。
     あわせて `spillable_store.cpp`、`pipeline_ir.cpp`（`PipelineContext::Reclaim`、並列 pull リトライ）、
     および join/agg 自動成長の `IsBudgetUnderPressure()` 事前ガードを外し、
     `kColumnar` 回収で回避可能なスピルを減らす。
   - **単独クエリ弾性上限（`GrowCeilingBytes`）**:
     `ActiveGrantCount() <= 1 && ActiveReleaseWaiters() == 0` かつ `TINYLAMB_QUERY_MEMORY_BYTES` 未設定のときに限り、
     `TryGrow` の上限を `GrantPoolMaxBytes()`（貸出可能な未使用 OLTP 下限を含む `kQuery` 天井）まで緩和する。
     2 件目のクエリ到着時・待機発生時・環境変数設定時は取得時の `max_grant_bytes_` に戻る。
     プランキャッシュの安全性のため `MaxGrantFromEnv()` は動的カウントに依存させない。

### クエリ内の配分

5. `G_q` は、その時点で入力を溜めているシンクだけで分ける。ビルドが終わったシンクの
   未使用分は次のパイプラインへ回す。
   - **常駐消費者と成長消費者の分離（`ActiveConsumerGuard::MarkResident` / `UpdateResidentBytes`）**:
     ビルド完了後のハッシュ表など固定サイズ状態へ移行した消費者は、
     `resident_consumers_` と `fixed_resident_bytes_` に計上され、`OperatorBudgetBytes()` の頭割り対象から外れる。
     計算式は `max(1, (granted - fixed_resident_bytes) / max(1, growing_consumers))`
     （`GrowingConsumerCount()` を `fixed_resident_bytes_` より先にロードし、競合時も小さめ側へ安全に倒す）。
     これにより、小さな常駐ハッシュ表が複数あっても成長時の `op_deficit * active` 増幅を起こさない。
   - **動的 `BeginWave` スケーリング**: `PipelineContext::BeginWave` は `wave_stage_count_` と `wave_start_used_` を保持し、
     L1a の `memory_budget_bytes` 上書き（`wave_dop_budget_ > 0`）が無い限り、
     ウェーブ中に付与が成長（または縮小）すると `LiveWaveShare()` が `max(1, (granted - wave_start_used_) / wave_stage_count_)` に追従する。
     L1a 上書き有効時は `wave_share_` を固定し、`DopBudgetBytes()` と分離する。
   - **OOC シンクの `TryGrow` 配線と固定 `budget / 2` の撤去**:
     `PipelineContext::TryGrowOperatorBudget` を共通ヘルパとして `FixedResidentBytes()` と `GrowingConsumerCount()`（および `wave_stage_count_`）で必要付与量を算出し、
     `chunk`（倍増／上限 64 MiB）失敗時は `exact_delta` にフォールバックする。
     `ExternalSorter`（`follow_grant_budget`）、`OocSortSink`（`op_budget_` atomic 化）、`OocDistinctSink`（`budget_bytes_` atomic 化）、
     `OocWindowSink`（`plan_memory_budget_bytes_` はプランナの見積もりとして初期の上限に使い、`TryGrowOperatorBudget` が成功した時点で以後の上限から外す。`SkewCallStream` 内の `deque_tracker_`/`slice_tracker_`/`minmax_` の `budget / 2` 分割は維持しつつ `in_mem_budget_` の `/2` を撤去）、
     `OocSetOpCoordinator`、`IncrementalSortSource` がスピル前に `TryGrow` を試みる。
   - **L12 パーティションチェーンの事前判定（`ShouldRunPartitionChain` / `AutoWirePartitionChains`）**:
     `AllowAutoGrow() && !AlwaysSpillEnabled() && !SpillRequested() && !HasWaveMemoryOverride()` かつ
     `OpMemoryOverrideBytes() == 0` のとき、`EffectiveBudgetWithReclaimableColumnar` は
     `OperatorBudgetBytes()` に `min(ReclaimableColumnarBytesEstimate(), grow_headroom) / max(1, growing_consumers, wave_stage_count)` を加算して `est_ws` と比較する
     （`grow_headroom` は `ctx.grant.GrowCeilingBytes() - granted` を使い、単独クエリの弾性上限および貸出可能な OLTP 下限と一致させる。
     `kColumnar` がピン留め済み・推定値 `0`・`AlwaysSpill`・自動成長無効のときは従来どおり事前配線する）。
6. シンクは「回収可能」として登録し、調停側からのスピル要求にチャンク境界で応じる。
7. シンクの種類ごとに最小予算 `B_min` を定数として持つ
   （目安は「出力 1 チャンク ＋（分割数 ＋ 1）× スピルのブロックサイズ」）。
8. 1 ワーカーあたりの予算が `B_min` を下回るなら、並列度を下げる。並列度を決める場所は
   1 か所にする（`TODO.md` S10 の「DOP 決定の 1 か所」と同じ場所）。
9. 行サイズが演算子予算の 1/4 を超えてもスピルできる。符号化不能な行や分割不能な集約状態には `kTooBigData` を返す。

### プランナ

10. （未達）プランナがコスト計算に使うメモリ予算は、実行時付与と同じ場所から
    求める。実行時と別の定数を持たない。現状は `plan/aggregation_plan.hpp` /
    `sort_plan.hpp` / `window_plan.hpp` がそれぞれ 64 MiB の自前既定定数を保持
    しており、上記 Status 行の例外注記のとおり未実装である。

### 旧演算子

11. 旧演算子は付与を使わない。`QueryMemoryBudget` を `query` プールを見る薄い窓口として残し、
    今までどおりそこから取る。旧演算子と一緒に消す（[ADR 0006](0006-ooc-parts-on-new-sinks-only.md)）。

## 検討した案

| 案 | 採否 |
|---|---|
| 静的な等分（元文書） | 不採用。同時クエリ数を扱えず、ビルド済みの演算子の分が無駄になる |
| 全クエリが 1 つの残量を取り合う（現状） | 不採用。後発の演算子が不利になり、結果が実行順に依存する |
| 演算子ごとの固定値（現状の一部） | 不採用。同時に動く数が増えると上限を超える |

## 影響

- 最小メモリ（1 GiB）では、論理 CPU の多いマシンで並列度が自動的に下がる。
- 付与の待ち時間が新しい遅延要因になる。待った時間と付与量を EXPLAIN ANALYZE と統計に出す。
- 待ち行列の時間切れの既定値を決め、`docs/environment_variables.md` に書く。

## 見直す条件

付与待ちが OLTP と OLAP の混在で遅延の原因になった場合は、クエリの種類ごとに
`query` プールを分ける（短いクエリ用の予約枠を持つ）ことを検討する。
