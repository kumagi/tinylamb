# TinylambIR — 圧縮列を直接扱う実行用の中間表現

**一部実装済み**。2026-12-06 時点の設計案を起点に、既存の PipelineGraph へ段階的に組み込んでいる。

現行の実装範囲と設計案との差分は [実行時の契約](73-execution-contract.md) に記載する。

実装順と進捗は [79 のロードマップ](79-lambir-roadmap.md) に集約する。適用条件は [77](77-optimization-rules.md)、検証方法は [78](78-verification.md) を参照する。

> **現行仕様の参照先と旧記述の整理方針（2026-12-21）**: 現行の規範・設計は **[73](73-execution-contract.md)（実行契約）・[74](74-lambir.md)（LambIR）・[75](75-distributed.md)（分散実行）** と 77〜79 に記載する。下表の 2026-12-06〜12-18 の記録にある「旧 68 方式（`67-scheme`）」「`SUM(DOUBLE)` の非正確案」「`SUM(INT64)` の途中溢れ案」「`RelProgram`・汎用 `Low IR`」は調査・試作時点の履歴であり、現行方針は **11 方式 PAX（`kPaxSchemeCount == 11`）・`ExactF64Sum`・`SUM(INT64)` の `Int128` 累積＋最終 `INT64` 範囲検査・`CodegenBuilder` による直接 LLVM IR 生成** に統一されている。過去に 68/67 方式があったことの名残（テスト名などのコード中の痕跡を含む）はコードから一掃し、P5〜P6 の移行完了に合わせて旧調査文書（[20](20-codec-primitives.md)〜[40](40-high-spec-v0.1.md)、[70](70-pipeline-ir-v0.1.md)、[80](80-low-spec-v0.1.md) 等）の旧記述もドキュメントから削除・整理する。

## 目的

圧縮実行・JIT・SIMD・push 型の実行を一つの仕組みで扱うために、LLVM-IR の手前に独自の中間表現を置く。上位の IR は **LambIR の 1 層**にまとめ、物理プラン選択後の最適化は LambIR のパスに集める（[74](74-lambir.md)）。やりたいことを一言で言えば、**圧縮済みの Structure of Arrays（SoA）を入力に取り、SoA を出力する処理**を、圧縮方式ごと・クエリの形ごとに手書きせず、合成と書き換えで作ることである。

調査時点の問題（`table/pax_chunk/` と 旧版の `pax_jit.cpp`（`1b170998`））:

- PAX の圧縮方式は 68 通り（`PaxChunk::Scheme` の 0〜67）。圧縮したままの述語評価や集約は、方式 × 演算子ごとに手書きのカーネル（`XxxRegionCountSum`、`XxxCompareMask` など）になっている。
- `pax_jit.cpp` の LLVM JIT も、圧縮したまま直接処理できるのは一部の方式だけで、式の形（`PaxDoubleAggShape`）や TPC-H Q1 専用の結果（`PaxJitQ1DoubleResult`）まで列挙している。
- 方式の多くは、少数の部品を重ねがけしたものを個別の番号として固めたもの（[20-codec-primitives.md](20-codec-primitives.md)）。

## 層の構成

上位 IR は `HighProgram` を土台とする LambIR 一層とし、四つの Tier で同じプログラムを扱う。詳細は [74](74-lambir.md) と [77](77-optimization-rules.md)。

```
Statement IR ─→ Cascades（memo、コストで候補を探す）
                  ↓ 物理プラン（ImportLamb で 1 回だけ取り込み、ここで捨てる）
LambIR（1 つの仕組み: 値と命令の表し方・検証・編集・分析・パスの並び）
  ├ Tier R  関係 DAG と状態の公開
  ├ Tier S  複数出力 SSA と状態更新
  ├ Tier E  符号化ビューと物理表現
  ├ Tier L  タイル・SIMD・先読みの領域属性
  ├─ 出口 1 → PipelineGraph（全ステージ、通常実行を含む）
  └─ 出口 2 → CodegenBuilder → LLVM IR → ORC JIT（対象ステージのみ）
                                      ↓ 生成関数を対応するステージに接続
             PipelineExecutor が同じ PipelineGraph を実行
```

Cascades が物理プランを選び、LambIR がその実現方法を決める。実行時は実測値とメモリの割り当てに合わせて調整する。JIT 対象のステージは `CodegenBuilder` で直接 LLVM IR に変換する。LLVM 無効時も同じ PipelineGraph を通常実行する。理由と先行例は [10-background-survey.md](10-background-survey.md)。

以前の文書の名前との対応: **TinylambIR-High** は LambIR、その「圧縮列の層」と「パイプラインの層」は LambIR の命令の種類、**TinylambIR-Low** は採用を見送った汎用 SSA の旧案、**`RelProgram`** は LambIR のステージの命令に当たる。

## 文書の構成

| ファイル | 内容 |
|---|---|
| [10-background-survey.md](10-background-survey.md) | 先行研究の調査（MLIR/LingoDB、Umbra、Data Blocks、Relaxed Operator Fusion、White-box Compression、F3/AnyBlox/Vortex）と、何を取り入れるか |
| [20-codec-primitives.md](20-codec-primitives.md) | 68 方式を約 21 個の部品に分解した表と、部品ごとの圧縮実行の規則。コーデックとの 3 段の契約 |
| [30-scheme-census.md](30-scheme-census.md) | TPC-DS / TPC-H / ClickBench / Public BI で実際に選ばれる方式と部品の計測 |
| [40-high-spec-v0.1.md](40-high-spec-v0.1.md) | **TinylambIR-High の圧縮列の層 v0.1 の仕様**（型・部品・演算・書き換え規則・正しさの規約） |
| [50-pipeline-layer.md](50-pipeline-layer.md) | TinylambIR-High のパイプラインの層の方針（コンパイル範囲、シンクとの境界、状態の型、スピルと再開、融合、コンパイルの判断とキャッシュ） |
| [60-operator-inventory.md](60-operator-inventory.md) | 12 ベンチの演算子・状態・式の棚卸し（実行経路、時間の配分、状態の型の優先順位、IR の入口の選択肢） |
| [70-pipeline-ir-v0.1.md](70-pipeline-ir-v0.1.md) | **パイプライン IR v0.1**（案 1: RelationalExecutor の経路を入口にした `RelProgram`。型・命令・TPC-H Q1/Q3/Q6 の IR の例・Low への下ろし方） |
| [72-nested-types.md](72-nested-types.md) | ARRAY と STRUCT を IR の値にする（型、値の置き方、`unnest` と `seg.agg`、進める順）。段階 1・2 は実装済み |
| [74-lambir.md](74-lambir.md) | **LambIR（設計案）**。上位の IR を HighProgram を土台にした 1 層にまとめ、関係・ステージ・圧縮列を同じ IR の命令の種類として持つ。行対応と MVCC 可視性、状態の公開、編集と分析の無効化、見積もり、キャッシュと実行の寿命、実行中の再最適化と JIT フック（4.12、4.13）、物理特性と CPU キャッシュを考慮した計画（4.14〜4.17）、書き込みと並列ハッシュ構築（4.18〜4.20）、LLVM IR の直接生成・スカラー式の完全対応・圧縮列の 2 段境界・ウォーム実行基盤とブロッキング演算高速化（6.1〜6.7）、分野別の完了条件（10〜10.4）、決定事項と今後の評価（11） |
| [75-distributed.md](75-distributed.md) | **分散実行（設計案）**。S3 上の不変データを対象に、スピルと交換で共通の論理区画、ステージごとの台数選択、1 台での完遂、プールのスケジューラ、断片の再実行、移行順序、TPC-DS SF10000 の試算 |
| [76-lambir-proposal.md](76-lambir-proposal.md) | 単機 OOC と HTAP の設計レビュー記録 |
| [77-optimization-rules.md](77-optimization-rules.md) | 共有解析、上流 `U1–U3`・基盤契約 `U4a–U4d` と LambIR 134 原子規則（既存 86［維持 38・分割 24・新規 24］＋12-22 新規 41＋12-28 新規 7［`E21, E22, K16, K17, L25, L26, M13`］、予約親 10 不変、7 直交軸・6 フェーズ・16 パス・`実態` 列付き）、停止条件 |
| [78-verification.md](78-verification.md) | Lean・TLA+、差分試験、LLVM IR と性能の確認 |
| [79-lambir-roadmap.md](79-lambir-roadmap.md) | **実装順と進捗**。Wave 0〜5 の依存関係、削除対象、完了条件 |
| [80-low-spec-v0.1.md](80-low-spec-v0.1.md) | **旧案・実装記録**。汎用 Low IR は移植しない。現行の設計は [74 §6](74-lambir.md) を参照 |

## 決定事項

| 日付 | 決定 | 根拠・参照 |
|---|---|---|
| 2026-12-06 | LLVM-IR の手前に独自 IR を置く。MLIR は使わず、小さな自前の IR にする | コンパイル遅延、依存の重さ、Linux（LLVM 18）と macOS（LLVM 23）の版の違いを変換層 1 か所に閉じ込めるため。[10](10-background-survey.md) |
| 2026-12-06 | High（宣言的・最適化する層）と Low（平らな SSA・ほぼ最適化しない層）の 2 層にする | LingoDB と Umbra の構成。[10](10-background-survey.md) |
| 2026-12-06 | 圧縮方式は「方式番号」ではなく「部品の木」として扱い、圧縮実行の規則は部品ごとに書く | 68 方式 × 演算子の手書きを、約 20 部品 × 2 種類の規則に減らす。[20](20-codec-primitives.md) |
| 2026-12-06 | 最初の部品は 8 個（Const、Raw/BitPack、For、Dict、Rle、Patch、Alp、Str）＋展開しかできない葉（Opaque） | 4 データセットでセルの 89〜99%、バイトの 93〜99% を部品で扱える。[30](30-scheme-census.md) |
| 2026-12-06 | 方式を増やすのは後回しにし、まず IR の仕様を固める | 68 方式のうち 4 データセットで使われたのは 27 方式だけ。[30](30-scheme-census.md) |
| 2026-12-06 | `SUM(DOUBLE)` は「正確な和を最後に 1 回だけ丸めた値」と定義する（案 B）。AVG も同様 | 並列度・圧縮実行・加算の順序によらず同じ結果になる。[40 §6.2](40-high-spec-v0.1.md) |
| 2026-12-06 | VarChar の `=`, `≠`, `<`, `≤`, `>`, `≥`, `In` を v0.1 の範囲に含める。照合順序は既存の `type/collation.hpp` に従う | [40 §2.7, §4.1](40-high-spec-v0.1.md) |
| 2026-12-06 | 選択はビットマスクを正規形とし、選ばれた行が少ない行単位の演算では行番号リストを併用する | [40 §1.1](40-high-spec-v0.1.md) |
| 2026-12-06 | Str の部品化は Template → FrontCode → DStream の順に試す | [40 §5.2](40-high-spec-v0.1.md) |
| 2026-12-07 | パイプラインの 1 段（スキャン → 演算子 → シンクの Consume）を 1 本にコンパイルする。Combine / Finalize / スピルは Proxy のまま | 頻度が低くネイティブ化の得が小さい。[50 §1](50-pipeline-layer.md) |
| 2026-12-07 | シンクの状態の更新は、まずベクタ単位の Proxy で呼び、呼び出しの計測を常備して遅いものからインライン化する | [50 §2](50-pipeline-layer.md) |
| 2026-12-07 | 生成コードはベクタの区切りでしか止まらない。更新型の状態は予約先払い、追記型の状態は水位までの巻き戻しで再開する。スピルは予算より手前で保守的に始める | [50 §4](50-pipeline-layer.md) |
| 2026-12-07 | ランタイムフィルタとモーセル並列は現行の仕組みのまま | [50 §7](50-pipeline-layer.md) |
| 2026-12-07 | コンパイルは、オプティマイザのコストで先に裏で始め、処理行数で確定させる 2 段構え。モーセル単位で生成コードに切り替える | [50 §8](50-pipeline-layer.md) |
| 2026-12-07 | IR の入口は RelationalExecutor の経路（案 1）。経路の選択は今のコードに残し、選んだ経路を `RelProgram` として書き出してコンパイルする。後処理（ソート・LIMIT・窓関数など）は IR の外のまま。後に Cascades に段を直接出させる形（案 2）へ寄せる | [60 §7](60-operator-inventory.md)、[70](70-pipeline-ir-v0.1.md) |
| 2026-12-10 | 結合の一致は、ビルド側のキーが一意なら「探索側の選択＋ビルド行の参照」、そうでなければ（探索行, ビルド行）の組の列 | [70 §8.1](70-pipeline-ir-v0.1.md) |
| 2026-12-10 | `agg.dense` は、キーの組の数 × 集約状態のバイト数が L2 の予算（初期値 256KB）に収まるときに使う。辞書のキーと、値域の狭い整数・日付のキーが対象 | [70 §8.2](70-pipeline-ir-v0.1.md) |
| 2026-12-10 | 導出表と 1 回だけ参照される CTE は外側のパイプラインに展開し、展開できないものだけ実体化して `scan.relation` で読む | [70 §8.3](70-pipeline-ir-v0.1.md) |
| 2026-12-10 | IR のテキスト表記はパーサを用意して往復で一致させ、ゴールデン試験・IR の単体試験・fuzzer の入力に使う | [70 §8.4](70-pipeline-ir-v0.1.md) |
| 2026-12-10 | perf の結果、TPC-H・TPC-DS の SF100 で時間の 26〜27% が展開、8〜14% がコピー。IR の最初の狙いは圧縮のままの絞り込みと遅延実体化 | [60 §3.1](60-operator-inventory.md) |
| 2026-12-10 | Low: ベクタはターゲットの自然な幅、制御は基本ブロック＋φ、Low のインタプリタを作る、LLVM のパスは O2 相当（コンパイル時間を計測して閾値に反映） | [80 §10](80-low-spec-v0.1.md) |
| 2026-12-10 | `RelProgram` のデータ構造・検証器・正規のテキスト形式を `ir/` 層に実装（ブランチ `ir/relprogram-core`） | [70 §8.5](70-pipeline-ir-v0.1.md) |
| 2026-12-10 | 参照インタプリタで IR の意味を定義（NULL、f64 の NaN と -0.0、i64 のエラー出口、集約、出力の順序）。SQL エンジンとの差分試験は Q1・Q3・Q6 で一致 | [70 §8.6](70-pipeline-ir-v0.1.md) |
| 2026-12-10 | SQL → `RelProgram` の組み立て（R1・R2、導出表と CTE は実体化）、エンジンの 2 か所の入口へのつなぎ込み、Low・Low のインタプリタ・LLVM（O2）への下ろし、型付きの実行時と Proxy。TPC-H SF1 の 22 問で結果が一致。速さは今の経路に届かない | [70 §8.7・§8.9](70-pipeline-ir-v0.1.md)、[80 §11](80-low-spec-v0.1.md) |
| 2026-12-10 | IR の意味をエンジンの行の順序の約束に合わせる: SUM(INT64) は途中の和の溢れでエラー、SUM(DOUBLE)・AVG は行の順に 1 つずつ足す（1 ワーカー）、グループは最初に現れた順、述語の f64 は IEEE、溢れは `kIsInfinity`、CASE は選んだ腕だけ、WHERE は寛容。ワーカーは連続した範囲を受け持ち、範囲の順に併合する | [70 §8.8](70-pipeline-ir-v0.1.md) |
| 2026-12-11 | SUM(DOUBLE) は正確さにこだわらない（範囲ごとの部分和を並列に）。連続した塊の動的な割り当て、集約表の区画ごとの並列併合、整数キーの `agg.upsert` と文字列の比較のインライン化、CASE の腕のマスクつき算術、結合をまたぐ例外を出しうる WHERE、LIKE、辞書符号化された文字列の上での絞り込み。evo-x2 の TPC-H SF1・SF30 で 22 問の結果が一致 | [70 §8.10](70-pipeline-ir-v0.1.md)、[80 §11](80-low-spec-v0.1.md) |
| 2026-12-17 | ARRAY / STRUCT: 列の要素の型をカタログに記録して INSERT で検査する（段階 4 で実装）。ORDER BY の ARRAY / STRUCT は IR で並べず実行器に任せる。値はスロット形式から始める。段階 1・2（リテラル、生成、読み出し、UNNEST）を実装 | [72 §9・§10](72-nested-types.md)、[70 §8.26](70-pipeline-ir-v0.1.md) |
| 2026-12-17 | 配列の上の副問い合わせ（72 の段階 3）を、結合も状態も使わず `unnest` と `seg.id` / `seg.agg` / `seg.collect` で畳む形で実装。相関のあるものは行ごとに、ないものは 1 度だけ計算する | [72 §10](72-nested-types.md)、[70 §8.27](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | すぐ広げる配列は作らず、`unnest %d, N` と `unnest.elem %m, x0, …` で要素を直接流す。新しい命令は足さない | [70 §8.28](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | master を取り込む。IR に入るのは利用者の文だけとし、内側の文はエンジンに任せる | [70 §8.29](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | 段階 4：ARRAY・STRUCT の列は部分の型をカタログに持ち、INSERT・UPDATE・MERGE で検査する。IR は型の分かる列を読む | [70 §8.30](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | 段階 5 の一部：ARRAY_AGG と、表から読む相関のない ARRAY(SELECT …) を IR で動かす | [70 §8.31](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | 段階 5 の続き：ANY_VALUE・LOGICAL・BIT・COUNTIF・STRING_AGG・ARRAY_CONCAT_AGG と集約の DISTINCT を IR で動かす | [70 §8.32](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | 段階 5 の続き：ROWS・RANGE の枠と、ウィンドウの ARRAY_AGG・STRING_AGG・FIRST/LAST/NTH_VALUE・COUNTIF を IR で動かす | [70 §8.33](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | 段階 5 の続き：等号で相関する ARRAY(SELECT …) を左外部結合にして IR で動かす | [70 §8.34](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | 段階 5 の続き：集約の中の ORDER BY（並べた導出表）と LIMIT（状態の上限 `agg_limits`） | [70 §8.35](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | DISTINCT の書き換えの AVG：整数は double の部分和に、NUMERIC はエンジンへ | [70 §8.36](70-pipeline-ir-v0.1.md) |
| 2026-12-18 | 段階 5 の続き：集約ごとに入力を並べる（`agg_orders`）。ORDER BY の違う集約が並ぶ文が IR で動く | [70 §8.37](70-pipeline-ir-v0.1.md) |
| 2026-12-19 | 上位の IR は LambIR の 1 層にし、土台は master の `HighProgram` とする。圧縮列とステージは LambIR の命令の種類にし、Low をコード生成の内部に置く当初案は、下記の直接生成の決定で更新した。ブランチの `RelProgram` の命令はステージの命令として移し、ブランチの実行経路は閉じる | [74](74-lambir.md) |
| 2026-12-19 | 並列の計画（並列度の上限、モーセルの大きさ、区画の数）は LambIR のパスが見積りから決め、実際のワーカー数は実行時に決める。Finalize や区画ごとの処理も LambIR のタスクとして表す。生成コードは 1 タスクを 1 スレッドで処理し、SIMD はできる限り明示的なベクタ型で出す。実行は今の `PipelineExecutor` が PipelineGraph を通して行う | [74 §4.10](74-lambir.md) |
| 2026-12-19 | ハッシュ結合のランタイムフィルタと RPT の受け渡しを、LambIR の `rf.build` / `rf.merge` / `rf.apply` と 1 本のパス `RuntimeFilterPlan` で扱う。構築と適応（標本取り・迂回）は実行時に残す | [74 §4.11](74-lambir.md) |
| 2026-12-19 | 通常実行と JIT に共通の計測・中断・再開契約を設ける。実行時の調整（L0）で足りず再計画の費用を回収できる場合、公開済み状態を保ち、LambIR で未着手部分だけを再最適化する（L1）。結合順などの再探索は将来の Cascades 拡張（L2）とする | [74 §4.12、4.13、10.1](74-lambir.md) |
| 2026-12-19 | 物理特性、表現、集約の能力、ガード、費用、最適化の記録をパスで共有する。CPU の L2 と LLC の共有範囲ごとに生存データと状態を見積もり、タイル長、モーセル、区画を別々に決める | [74 §4.14〜4.17、10.2、付録 A.6](74-lambir.md) |
| 2026-12-19 | `WritePlanning` が実体化位置、宛先、順序、所有権、書き込み方式を決める。並列ハッシュ構築では予約範囲と区画所有を分け、行ごとの mutex を避ける。Software Write Combining は区画への連続出力から評価する | [74 §4.18〜4.20、10.3](74-lambir.md) |
| 2026-12-19 | 汎用 Low IR を挟む案を取り下げる。`CodegenBuilder` が LambIR のステージから LLVM IR を直接生成する。ORC が生成した関数を通常実行と共通の PipelineGraph に接続する | [74 §6.1、6.2、10.4](74-lambir.md) |
| 2026-12-20 | 分散実行では、スピルの区画とワーカーに配る区画を同じものにし、区画数を台数と無関係に決める。1 台でもスピルして完遂する。台数はステージごとに、最速の見積りから 10% 以内に入る最少の数を選ぶ。結合順と交換方式は Cascades、断片と区画は LambIR が決める | [75](75-distributed.md) |
| 2026-12-20 | 同時実行はプールに 1 つのスケジューラがスロットを貸して調整する。最初はマスターに同居させ、マスターを複数にするとき別プロセスに切り出す。1 スロットでも空いていれば始めて途中で広げ、実行中のタスクは横取りしない。ワーカーが受け入れの最終判断を持つ | [75 §4.6](75-distributed.md) |
| 2026-12-20 | 分散の主軸は、小さい側を配る結合を含む「最初の集約まで」とする。小さい側が 1 台のメモリに収まらない結合と、全台に配るより両側を分けて送る方が速い結合にはシャッフル結合を使い、受け持ちが溢れたら各ワーカーのグレース処理に任せる。交換の出力は封印単位ごとに採用し、受け手は届いた分から一度だけ併合する。スピルと交換の置き場所は、ローカルディスク、直接送信、S3 の実測帯域と遅延から選ぶ | [75 §4.7、4.8、5](75-distributed.md) |
| 2026-12-20 | ワーカー間では行ではなく列のチャンクを送り、辞書と FOR はできるだけ圧縮したまま振り分ける。メモリ、直接送信、ディスク、S3 で同じ形式を使い、区画番号は辞書コードではなく値から計算する。Arrow への変換はクライアントへの出口だけで行う | [75 §4.9](75-distributed.md) |
| 2026-12-20 | スカラー式の未対応をなくし、実行用の式表現を LambIR のステージ SSA 命令へ一本化する（`AST` を意味基準に残し、全式対応後に `LowProgram` → `BytecodeProgram` を廃止）。Tier 1 演算の直接 LLVM IR 生成と Tier 2 全組込み関数用の `call_builtin` C ABI 関数群、`TIMESTAMP`/`DATETIME`/`TIME`/`INTERVAL` の独立型化（`VARCHAR` 相乗りの廃止）、エラーマスクのデータフロー伝播、短絡内の相関副問い合わせの `active_mask` 領域呼び出し分解、ステージ局所の可変長アリーナ課金 ABI を計画に入れる | [74 §1.2、4.1、6.5、10、11.1](74-lambir.md) |
| 2026-12-20 | 圧縮列は動的ポインタ木を組まず、現行の 11 方式 PAX・14 タグ TLCS を覆う固定サイズの値型ディスクリプタとして `Representation` に直結させる。1 列 × SubRegion 単位の圧縮述語・単一列集約と、少数の正規表現（`Flat` / `DictCodes` / `ForBitPack` / `Rle` / 行 ID）を読む融合 JIT ステージを 2 段に分けて `11^列数` の爆発を防ぐ。スキャン入口で MVCC 可視性 `visibility: AllVisible \| Bitmask` を第一級に扱い、閉じた集約は `AllVisible` 範囲に限定する | [40](40-high-spec-v0.1.md)、[74 §4.1、4.14、6.6、10、11.1](74-lambir.md) |
| 2026-12-20 | 中断・再開はタイル境界冪等（予約先払い・水位ロールバック）を基本とし、行内カーソルは 1 対多の `join.probe` と `unnest` のみに限る。SWC は戻る前に必ず排出する。再最適化は wave 完了境界の L1a に絞り L1b・L2 は凍結する。パス間の直積探索をやめて解析式＋少行数証明時の O(1) 短絡＋`ExecutionFrame` 再利用とし、`CodeCache` の `ScopedReclaimHook` 接続、軽量 LLVM パス構成、メタデータ無効・1 レーンの診断生成モードを備える | [74 §4.1、4.5、4.9、4.12、4.13、4.20、6.4、11.1](74-lambir.md) |
| 2026-12-20 | Cascades と LambIR は `executor/detail/` に置く `PhysicalFacts`・`AggregateCapabilities`・データ移動コスト式を共有し、分散の小表結合は `adaptive_exchange(broadcast \| shuffle)` で `D*` と同時に最終選択する。`SUM(INT64)` は途中 `Int128` 累積＋最終 `INT64` 範囲検査に統一する。分散では S3 メタデータ（`DirGroup` スライス記述子）の断片同梱、全体ソート用の `range(bounds)` 交換、連続区画塊での移管を入れる。バルク DML は書き込みシンクまで `DataChunk` のまま流して `Row` 変換を極力なくす。形式検証は `DomainId`・`Guard` を Lean、公開順序と分散の封印単位併合・リースを TLA+ で扱い、旧 68 方式の痕跡はコードと文書から段階的に消す | [74 §3、4.15、4.18、6.6、7、8、11.1](74-lambir.md)、[75 §3、4.2、4.4、4.5、7、9](75-distributed.md) |
| 2026-12-20 | ウォーム実行（2 回目以降）で外部エンジンに対する構造的死角をなくす 6 項目を計画に組み込む: ①上流 Cascades の単一 `Memo` 統合（`EagerAggOverJoin`・`groupjoin`）と Neumann-Kemper 一般非相関化＋Magic Sets、②`ProcessMemoryBudget`（`kQuery`）配下のフォールト済み大判スラブ再利用プール（`ScopedReclaimHook` 回収）、③`TlcsFile` ウォーム狭幅キャッシュ・全型＋値域 1/2/4B パック対応 `TupleRowLayout`（Compressed Materialization）・`Decimal64`/`Decimal128` 固定小数点、④高 NDV 2 段 Radix Partitioned GroupAgg・JIT 正規化キー Radix Sort・Window Segment Tree＋単一区画内並列（50 §1 の「Proxy のまま」を更新）、⑤`StageWaveEnd` 全体バリア廃止と `kDone` 駆動の細粒度 Work-Stealing、⑥`StringSlice` 先頭 8B `i64` JIT 比較＋salt タグ・TLCS mmap／辞書からのゼロコピー文字列ピン留め・定数 `LIKE` の AVX2/NEON SIMD 走査 | [50 §0](50-pipeline-layer.md)、[74 §3、4.9、4.10、4.14、6.5、6.7、8、10、11.1](74-lambir.md)、[optimizer_improvements.md Phase 10](../optimizer_improvements.md) |
| 2026-12-20 | 並列化は、別々のモーセル、行のタイル、非同期の境界の順に使う。非同期の境界は I/O など待つ資源や並列度が違う箇所に限り、スレッドを段階に固定せず、容量を限ったキューと共通の Work-Stealing で動かす。列・式ごとの分割は実測で必要になるまで実装しない | [74 §4.10](74-lambir.md) |
| 2026-12-21 | [77](77-optimization-rules.md) を 48 規則から 86 原子規則（維持 38・10 規則の分割 24・新規 24、ID 再利用ゼロ・親 10 ID 永久予約、7 直交軸・6 フェーズ）へ改訂。Wave A（`56b4afab`）実測を受け、W2.2 残余 152 組込みの個別移植を一時停止して Step 0–2 を前倒しし、残余は汎用タイル ABI `call_builtin`（`M4`）で一括収容する。`U3` の時刻・期間は 9 桁 ns（16 B/8 B）と 24 B `IntervalValue` を維持、`K5b` を `E10` より先行、セッション内 `CeFeedbackCache` を正式採用 | [77](77-optimization-rules.md)、[79](79-lambir-roadmap.md)、[74 §4.12](74-lambir.md) |

## 未決・実測待ち

- 行番号リストに切り替える閾値（初期値 N/32）。
- 正確な累積器（superaccumulator）の実装方式と、SUM(DOUBLE) の速度への影響。
- 符号化器のヒント（直前の方式の使い回し）を止めたとき、選ばれる方式がどう変わるか（[30](30-scheme-census.md) の注意点）。
- `agg.dense` の状態とタイルの同時生存量、SMT・共有 LLC の競合、行番号リストへの切り替えの閾値を実測し、[74 §4.16](74-lambir.md) の予算を校正する。
- 時間の 46% を分解するための計測（perf の利用、または RelationalExecutor の経路ごとのタイマー。[60 §8](60-operator-inventory.md)）。
- ベクタの大きさの式、プリフェッチの距離、コンパイル開始のコスト閾値 `C_hi` の実測。
