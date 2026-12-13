# 70. TinylambIR-High パイプライン IR v0.1（案 1: RelationalExecutor の経路を入口にする）

状態: **案（未実装）**。2026-12-07 版。
前提: [60 §7](60-operator-inventory.md) の案 1 を採用した。IR の入口は Cascades の物理プランではなく、`RelationalExecutor` が選んだ実行経路。圧縮列の層は [40](40-high-spec-v0.1.md)、パイプラインの層の方針は [50](50-pipeline-layer.md)。

## 0. 要約

- 1 つの SELECT 文の実行を、**`RelProgram`**（パイプラインの列と状態の集まり）として表す。
- パイプラインは「ソース（TLCS のブロック、または実体化済みの `Relation`）→ ベクタの計算 → 状態への操作」を 1 本のループにしたもの。状態（結合のハッシュ表、集約表など）はパイプラインの間で受け渡され、ビルドしてから探索する、という依存関係を作る。
- 値は SSA。型は「圧縮列（`EncCol`）」「選択（`Sel`）」「展開したベクタ（`Vec`）」「状態（`State`）」の 4 種類が中心。
- `RelationalExecutor` の今の経路（R1: 単一表の集約、R2: BuildInput の結合と融合集約）を IR で書き出し、対応できない形は今のコードのまま実行する。後処理（ソート・LIMIT・窓関数など、R3）は IR の外のまま。

## 1. 今の経路と IR の対応

| 経路 | 今の実装 | IR での表し方 |
|---|---|---|
| R1 単一表のスキャン＋絞り込み＋集約 | `TryRunColumnarTlcsAggregate`、typed stream aggregate | ソースが TLCS のパイプライン 1 本 ＋ `AggTable`（または `AggScalar`）。§5.1、§5.2 |
| R2 FROM の各ソースのスキャン | `BuildInput` のソースごとの処理（局所の述語、`ScanRuntimeFilter`、射影、`DeferredLSTableProbe`） | ビルド側のパイプライン（スキャン → 絞り込み → `join.build`） |
| R2 ペアごとのハッシュ結合 | `build_input_joins.cpp`、`FlatJoinValueBuckets` | `JoinTable` 状態。ビルド側のパイプラインが `join.build`、探索側のパイプラインが `join.probe` |
| R2 最後の結合での融合（GROUP BY・集約・HAVING・TopN） | `TryFusedGroupedJoin`（`GroupedJoinFusionSpec`、`ProgramShape` による式の形の分類） | 探索側のパイプラインの末尾が `agg.upsert` / `agg.update`。HAVING と TopN は `finalize` の後段。**式は形を列挙せず、ベクタの演算の組み合わせで書く** |
| ランタイムフィルタ | `RuntimeFilterGroup`、`AttachRuntimeFilter` | `rf` 値。ビルド側で `rf.publish`、探索側のスキャンで `filter.rf`（圧縮列の層の述語） |
| R3 後処理 | `relational_projection.cpp`、`relational_sort_limit.cpp` | IR の外（`finalize` が `Relation` を返し、そこから先は今のまま） |

### 1.1 IR を作る場所

`RelationalExecutor` の中で、経路を選ぶ判断はそのまま残す。今は「経路を選んだらすぐ実行する」ところを、「経路を選んだら IR を組み立てる」に置き換える。

1. `relational.cpp` で R1 を選ぶ地点と、`BuildInput` で各ソース・各結合・最後の融合を選ぶ地点に、IR の組み立て（`RelProgramBuilder`）を差し込む。
2. 組み立てに成功した文は `RelProgram` として、コンパイル（[50 §8](50-pipeline-layer.md) の判断に従う）または IR のインタプリタで実行する。
3. 組み立てられない形（未対応の演算子・式・副問い合わせなど）が 1 つでもあれば、その文は今のコードで実行する。対応範囲は段階的に広げる。

## 2. 値と型

| 型 | 意味 | 寿命 |
|---|---|---|
| `Block<T>` | 表 T の TLCS の 1 ブロック（モーセル）。列を `col` で取り出す | 1 回のループの反復 |
| `EncCol<L>` | 1 ブロック × 1 列の圧縮列（[40 §2.2](40-high-spec-v0.1.md)） | 同上 |
| `Sel` | 選択。`Bitmask` が正規形、必要に応じて `RowList`（[40 §1.1](40-high-spec-v0.1.md)） | 同上 |
| `Vec<L>` | 選ばれた行だけを詰めて展開したベクタ（NULL のビットマップ付き） | 同上 |
| `Codes<D>` | 辞書 D のコードのベクタ（辞書の列をコードのまま運ぶ） | 同上 |
| `Hash` | 64 ビットのハッシュ値のベクタ | 同上 |
| `Matches` | 結合の一致の組（探索側の行番号、ビルド側の行の参照）の列 | 同上 |
| `GroupIds` | 集約表のグループ番号のベクタ | 同上 |
| `Const<L>` | 定数。**キャッシュのため、値は引数として外から渡す**（[50 §8.2](50-pipeline-layer.md)） | 文 |
| `State<K>` | 状態（`JoinTable`、`AggTable`、`AggScalar`、`TopN`、`RelationBuffer`） | 文 |
| `RF` | ランタイムフィルタ（ビルドが終わると確定する） | 文 |

`L` は論理型（`i64`、`date`、`f64`、`str`）。ベクタの演算は、選択とベクタの長さが一致するように型で検査する。

## 3. 命令

### 3.1 ソースと列

| 命令 | 型 | 意味 |
|---|---|---|
| `scan.tlcs T cols=[…] rf=[…]` | → `Block<T>` | パイプラインのソース。モーセル（TLCS のブロック）ごとに 1 回反復する。ゾーンマップと `rf` による**ブロック単位の読み飛ばし**はここで行う |
| `scan.relation R cols=[…]` | → `Block<R>` | 実体化済みの `Relation`（CTE、副問い合わせの結果、R3 から戻した中間結果）を読むソース。列は `Raw` の `EncCol` として見える |
| `col b.name` | `Block` → `EncCol<L>` | 列の取り出し。この時点では展開しない |

### 3.2 圧縮列の層（[40 §4](40-high-spec-v0.1.md) をそのまま命令にしたもの）

| 命令 | 型 | 意味 |
|---|---|---|
| `filter.cmp c op k` / `filter.range c lo hi` / `filter.in c set` / `filter.null c` | `EncCol`, `Sel` → `Sel` | 述語。書き換え規則で圧縮のまま評価する。入力の選択との AND を返す |
| `filter.rf c rf` | `EncCol`, `RF`, `Sel` → `Sel` | ランタイムフィルタ（密なビット集合は `In` として、ブルームフィルタ系は Proxy の判定で） |
| `gather c s` | `EncCol<L>`, `Sel` → `Vec<L>` | 選ばれた行だけを展開する（遅延実体化） |
| `codes c s` | `EncCol<str>`, `Sel` → `Codes<D>` | 辞書の列をコードのまま取り出す（[40 §4](40-high-spec-v0.1.md) の `GroupKeys`） |
| `agg.block c a s` | `EncCol`, `Sel` → 部分集約 | 圧縮のまま集約（[40 §5.1](40-high-spec-v0.1.md)）。GROUP BY のない集約で使う |

### 3.3 選択とベクタの計算

| 命令 | 意味 |
|---|---|
| `sel.and` / `sel.or` / `sel.not` / `sel.count` | 選択の組み立て（NOT は 3 値論理: 非 NULL かつ偽） |
| `sel.from_vec v` | 真偽値のベクタ（NULL は偽）から選択を作る。式の述語で使う |
| `sel.from_matches m` | 結合の一致から、探索側で一致した行の選択を作る（semi / inner の後で使う） |
| `add` / `sub` / `mul` / `div`（`.i64.chk` は溢れたらエラー出口、`.f64` は IEEE） | 算術 |
| `cmp.op` / `and` / `or` / `not` / `select c a b`（CASE） / `coalesce` / `cast` | 比較・論理・CASE・キャスト |
| `extract.part` / `date.add` / `str.len` / `str.prefix` / `str.eq` | 日付と文字列の基本演算（[50 §6](50-pipeline-layer.md)） |
| `call @proxy(…)` | 既存の評価器・関数をベクタ単位で呼ぶ（LIKE の一般形、正規表現、UDF など） |
| `hash v…` | キーのハッシュ値（CRC 系。複合キーは混ぜ合わせる） |
| `stage` | ステージング点（[50 §5.2](50-pipeline-layer.md)）。ここで SIMD 区間とランダムアクセス区間を区切る |

### 3.4 状態の操作

| 命令 | 状態 | 意味 | 当初の実装 |
|---|---|---|---|
| `join.build J keys=[…] hash=h payload=[…] s` | `JoinTable` | ビルド側の行を追加する（追記型。中断時は水位まで巻き戻す [50 §4.2](50-pipeline-layer.md)） | Proxy（`FlatJoinValueBuckets` 系をベクタ単位の入口で包む） |
| `rf.publish J key -> rf` | `JoinTable` → `RF` | ビルドが終わったら、キーの集合からランタイムフィルタを作る | Proxy（今の `RuntimeFilterGroup` を作る処理） |
| `join.probe J keys=[…] hash=h kind=inner\|semi\|anti\|left s` | `JoinTable` → `Matches` | 探索。プリフェッチのため、手前に `stage` を置く | Proxy → 計測後にインライン化 |
| `join.payload J m col` | → `Vec<L>` | 一致したビルド側の行から列を取り出す | Proxy |
| `agg.upsert A keys=[…] hash=h s` | `AggTable` → `GroupIds` | グループを探し、なければ作る（更新型。ベクタの前に予約 [50 §4.1](50-pipeline-layer.md)） | Proxy（今の融合集約の表を包む） |
| `agg.update A g kind v` | `AggTable` | 集約値を更新する。`kind` は `count`、`sum.i64`（Int128）、`sum.f64.exact`（正確な和 [40 §6.2](40-high-spec-v0.1.md)）、`min`、`max`、`avg`（和と個数） | Proxy → インライン化の第一候補 |
| `agg.dense A codes=[…]` | `AggTable` → `GroupIds` | キーがすべて辞書のコードなら、コードの組から直接グループ番号を計算する（ハッシュ表を使わない） | IR で直接 |
| `topn.offer N key=[…] payload=[…] s` | `TopN` | 上位 N 件の候補に入れる | Proxy |
| `buffer.append B cols=[…] s` | `RelationBuffer` | 実体化して後段に渡す | Proxy |

### 3.5 パイプラインと文

```
relprogram <名前>(<定数の引数>) {
  state <名前> : <状態の型>
  pipeline <名前> <ソース> [after <パイプライン>…] { <命令の列> }
  finalize <状態> -> <出力>          // Proxy（Combine / Finalize）。出力は Relation か次の状態
}
```

- パイプラインの本体は、モーセルごとに 1 回実行される関数としてコンパイルされる。ワーカーごとの局所状態とマージは今の仕組みを使う（[50 §7](50-pipeline-layer.md)）。
- `after` は依存関係（ビルドが終わってから探索を始めるなど）。`rf` を使うパイプラインは、それを作るパイプラインの後になる。

## 4. 型の上での注意

- `Vec` は常に NULL のビットマップを持つ。NULL を含みうるかは型の属性として持ち、NULL になりえないと分かっている箇所では NULL の処理を省く（LingoDB の NULL 除去パスと同じ考え方）。
- `.chk` の付いた整数演算と、`agg.update … sum.i64` の溢れは、`Status` を返して関数を抜けるエラー出口になる（例外は使わない）。
- 中断（スピルのための再開）は、ベクタの区切りでしか起こらない。`agg.upsert` の手前で予約が失敗したら、そのベクタを始める前に戻る。

## 5. 例

以下は TPC-H のクエリ（`build/benchmarks/tpch-three-*/dataset/tinylamb/` の文）を、今の経路に沿って IR にしたもの。`%` は SSA の値、`$` は外から渡す定数。

### 5.1 TPC-H Q6（R1: GROUP BY なしの単一表の集約）

```sql
SELECT sum(l_extendedprice * l_discount) AS revenue FROM lineitem
WHERE l_shipdate >= date '1994-01-01' AND l_shipdate < DATE '1995-01-01'
  AND l_discount BETWEEN 0.08 - 0.01 AND 0.08 + 0.01 AND l_quantity < 25;
```

```
relprogram q6($d0: date, $d1: date, $lo: f64, $hi: f64, $q: f64) {
  state revenue : AggScalar<sum.f64.exact>

  pipeline p0 scan.tlcs lineitem cols=[l_shipdate, l_discount, l_quantity, l_extendedprice] {
    %b   = scan.tlcs lineitem
    %s0  = filter.range (col %b.l_shipdate) [$d0, $d1)      // BitWeave / EliasFano のまま
    %s1  = filter.range (col %b.l_discount) [$lo, $hi], %s0  // ALP なら仮数の整数範囲に変換
    %s2  = filter.cmp   (col %b.l_quantity) < $q, %s1
    %ep  = gather (col %b.l_extendedprice), %s2               // 生き残った行だけ展開
    %dc  = gather (col %b.l_discount), %s2
    %v   = mul.f64 %ep, %dc
    agg.update revenue _ sum.f64.exact %v
  }
  finalize revenue -> relation(revenue: f64)
}
```

- 絞り込みの 3 つは、どれも圧縮のまま評価される。`l_discount` が ALP なら [40 §6.1](40-high-spec-v0.1.md) の厳密な閾値で仮数の比較になり、共有辞書なら通過表になる。
- 展開されるのは、生き残った行の 2 列だけ。

### 5.2 TPC-H Q1（R1: 辞書の列での GROUP BY）

```sql
SELECT l_returnflag, l_linestatus, sum(l_quantity), sum(l_extendedprice),
       sum(l_extendedprice * (1 - l_discount)),
       sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)),
       avg(l_quantity), avg(l_extendedprice), avg(l_discount), COUNT(*)
FROM lineitem WHERE l_shipdate <= DATE '1998-09-18'
GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus;
```

```
relprogram q1($d: date) {
  state g : AggTable<keys=(l_returnflag: str, l_linestatus: str),
                     aggs=(sum.f64.exact, sum.f64.exact, sum.f64.exact, sum.f64.exact,
                           avg.f64, avg.f64, avg.f64, count)>

  pipeline p0 scan.tlcs lineitem cols=[l_shipdate, l_returnflag, l_linestatus,
                                       l_quantity, l_extendedprice, l_discount, l_tax] {
    %b   = scan.tlcs lineitem
    %s   = filter.cmp (col %b.l_shipdate) <= $d
    %rf  = codes (col %b.l_returnflag), %s                   // 共有辞書のコード
    %ls  = codes (col %b.l_linestatus), %s
    %gid = agg.dense g codes=[%rf, %ls]                       // コードの組から直接グループ番号
    %q   = gather (col %b.l_quantity), %s
    %ep  = gather (col %b.l_extendedprice), %s
    %dc  = gather (col %b.l_discount), %s
    %tx  = gather (col %b.l_tax), %s
    %one_m_d = sub.f64 1.0, %dc
    %disc    = mul.f64 %ep, %one_m_d
    %charge  = mul.f64 %disc, (add.f64 1.0, %tx)
    agg.update g %gid sum.f64.exact %q
    agg.update g %gid sum.f64.exact %ep
    agg.update g %gid sum.f64.exact %disc
    agg.update g %gid sum.f64.exact %charge
    agg.update g %gid avg.f64 %q
    agg.update g %gid avg.f64 %ep
    agg.update g %gid avg.f64 %dc
    agg.update g %gid count
  }
  finalize g -> relation(...)     // ORDER BY は R3（今のまま）
}
```

- 今の `pax_jit.cpp` は、この形のために `PaxJitQ1DoubleResult` と `PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol` を専用に持っている。IR では、普通のベクタ演算（`sub`・`mul`・`add`）の組み合わせで書けるので、専用の形は要らない。
- `l_returnflag` と `l_linestatus` は共有辞書（kNarrowDict）なので、`agg.dense` でハッシュ表を使わずに、コードの組をそのまま添え字にできる。

### 5.3 TPC-H Q3（R2: 結合 2 段と、最後の結合での融合集約・TopN）

```sql
SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority
FROM customer, orders, lineitem
WHERE c_mktsegment = 'FURNITURE' AND c_custkey = o_custkey AND l_orderkey = o_orderkey
  AND o_orderdate < date '1995-03-29' AND l_shipdate > date '1995-03-29'
GROUP BY l_orderkey, o_orderdate, o_shippriority
ORDER BY revenue DESC, o_orderdate LIMIT 10;
```

```
relprogram q3($seg: str, $d: date) {
  state jc  : JoinTable<key=(c_custkey: i64)>                        // semi（存在だけ）
  state jo  : JoinTable<key=(o_orderkey: i64), payload=(o_orderdate: date, o_shippriority: i64)>
  state g   : AggTable<keys=(l_orderkey: i64, o_orderdate: date, o_shippriority: i64),
                       aggs=(sum.f64.exact)>
  state top : TopN<10, order=(agg0 desc, o_orderdate asc)>

  pipeline p_cust scan.tlcs customer cols=[c_custkey, c_mktsegment] {
    %b  = scan.tlcs customer
    %s  = filter.cmp (col %b.c_mktsegment) = $seg                    // 辞書なら通過表
    %k  = gather (col %b.c_custkey), %s
    %h  = hash %k
    join.build jc keys=[%k] hash=%h payload=[] %s
  }
  %rf_c = rf.publish jc c_custkey after p_cust

  pipeline p_ord scan.tlcs orders cols=[o_orderkey, o_custkey, o_orderdate, o_shippriority]
                 rf=[%rf_c on o_custkey] after p_cust {
    %b  = scan.tlcs orders
    %s0 = filter.cmp (col %b.o_orderdate) < $d
    %s1 = filter.rf (col %b.o_custkey) %rf_c, %s0                     // 圧縮のまま
    %ck = gather (col %b.o_custkey), %s1
    stage
    %m  = join.probe jc keys=[%ck] hash=(hash %ck) kind=semi %s1
    %s2 = sel.from_matches %m
    %ok = gather (col %b.o_orderkey), %s2
    %od = gather (col %b.o_orderdate), %s2
    %sp = gather (col %b.o_shippriority), %s2
    join.build jo keys=[%ok] hash=(hash %ok) payload=[%od, %sp] %s2
  }
  %rf_o = rf.publish jo o_orderkey after p_ord

  pipeline p_li scan.tlcs lineitem cols=[l_orderkey, l_shipdate, l_extendedprice, l_discount]
                rf=[%rf_o on l_orderkey] after p_ord {
    %b   = scan.tlcs lineitem
    %s0  = filter.cmp (col %b.l_shipdate) > $d
    %s1  = filter.rf (col %b.l_orderkey) %rf_o, %s0
    %lk  = gather (col %b.l_orderkey), %s1
    %h   = hash %lk
    stage                                                             // ここでプリフェッチ
    %m   = join.probe jo keys=[%lk] hash=%h kind=inner %s1
    %od  = join.payload jo %m o_orderdate
    %sp  = join.payload jo %m o_shippriority
    %ep  = gather (col %b.l_extendedprice), %m
    %dc  = gather (col %b.l_discount), %m
    %rev = mul.f64 %ep, (sub.f64 1.0, %dc)
    %gid = agg.upsert g keys=[%lk, %od, %sp] hash=(hash %lk, %od, %sp) %m
    agg.update g %gid sum.f64.exact %rev
  }
  finalize g -> top        // 集約の結果を TopN に流す（今の融合経路の topn_limit と同じ）
  finalize top -> relation(l_orderkey, revenue, o_orderdate, o_shippriority)
}
```

- 結合の順序（customer → orders → lineitem）とランタイムフィルタの位置は、今の `BuildInput` が選んだものをそのまま書いている。IR は経路を選び直さない。
- `stage` の位置で SIMD 区間（絞り込み・ハッシュ値の計算）とランダムアクセス区間（探索・集約）が分かれる。`join.probe` の前でベクタ全体のバケット位置を計算し、プリフェッチを発行してから探索する（[50 §5.2](50-pipeline-layer.md)）。
- 今の `TryFusedGroupedJoin` が `GroupedJoinFusionSpec` と `ProgramShape` で専用に処理している「最後の結合 → 集約 → TopN」は、`p_li` の末尾と 2 つの `finalize` で表せる。

## 6. TinylambIR-Low への下ろし方の例

Q6 の `p0` のうち、`l_discount` が `Patch→Alp→For→BitPack`（ALP で、内側が BitWeave）のブロックについて、`filter.range` を下ろした結果のイメージ（Low は平らな SSA。ここでは疑似コード）。

```
// 定数 $lo, $hi は、ブロックの指数 e ごとに、仮数の整数範囲 [t_lo, t_hi) に変換済み
//（f(m) = double(m) / F[e] を使った二分探索。40 §6.1）
//   さらに For の base b を引いて、ビット詰めの値の範囲 [u_lo, u_hi) にしておく
loop i in 0 .. n step 8:                           // AVX-512 なら 8 レーン
  u    = bitunpack.w(block.payload, i)              // 詰めたまま取り出し
  m    = (u >= u_lo) & (u < u_hi)                   // 仮数の範囲 → マスク
  sel[i/64] |= movemask(m) << (i % 64)
// ALP の例外（位置の昇順リスト）は別ループで値を直接比較し、選択の該当ビットを上書き
loop k in 0 .. nexc:
  pos = exc.pos[k]; v = exc.val[k]
  setbit(sel, pos, ($lo <= v) & (v <= $hi))
sel = sel & sel_in
```

展開（`double(m) / F[e]` の計算）は一度も起こらない。

## 7. v0.1 の対応範囲と実装の順番

1. **IR のデータ構造・検証器・テキストの出力とパーサ**（`RelProgram` をダンプでき、EXPLAIN に出せ、テキストから読み戻せる。§8.4）。→ 2026-12-10 実装（§8.5。EXPLAIN への出力はまだ）。
2. **IR のインタプリタ**（ベクタ単位）。状態の操作はすべて Proxy。正しさの基準として、今の経路と差分試験をする。→ 2026-12-10 参照インタプリタと、SQL エンジンとの差分試験を実装（§8.6）。状態は今は IR 側の素朴な実装で、既存の部品を包む Proxy への置き換えは手順 6 で行う。
3. **R1 の組み立て**（単一表の集約。Q1・Q6・ClickBench の大半）。→ 2026-12-10 実装（§8.7）。
4. **R2 の組み立て**（ソースのスキャン、ハッシュ結合の連鎖、最後の結合の融合集約と TopN、ランタイムフィルタ）。→ 2026-12-10 実装（§8.7）。
5. **TinylambIR-Low と LLVM への下ろし**（まず圧縮列の層の 4 形と、ベクタの算術）。→ 2026-12-10 実装（[80 §11](80-low-spec-v0.1.md)）。圧縮列の層の 4 形はまだで、展開済みの列の上のスカラーのループ。
6. **Proxy の計測とインライン化**（`agg.update`、`join.probe` から）。→ 計測の仕組みと `agg.update`（count・sum.i64・sum.f64・avg.f64）のインライン化まで（§8.9）。`join.probe` は Proxy のまま。

対応しない形（相関副問い合わせ、窓関数、集合演算、外部結合の一部、DISTINCT 集約など）は、その文全体を今のコードで実行する。導出表と CTE は §8.3 のとおり対象に含める。

## 8. 決定事項（2026-12-10）

### 8.1 結合の一致（`Matches`）: 一意キーは高速路、それ以外は組の列

- `JoinTable` は、ビルドが終わった時点でキーが一意かどうかを性質として持つ（`unique`）。
- **一意のとき**: `Matches` は「探索側の選択（`Sel`）＋ 一致した行ごとのビルド側の行の参照（`u32` のベクタ）」。行数は増えないので、後段の `gather` は探索側の選択をそのまま使える。TPC 系の主キー・外部キーの結合の大半はこちらに乗る。
- **一意でないとき**: `Matches` は（探索側の行番号 `u16`, ビルド側の行の参照 `u32`）の組の列に展開する。組の数がベクタの幅を超える場合は、ベクタの幅ごとに区切って後段に流す（1 回の探索が複数回の出力になる）。区切りはベクタの区切りなので、[50 §4](50-pipeline-layer.md) の中断・再開の規則がそのまま使える。
- 型の上では `Matches<unique>` と `Matches<multi>` を区別し、後段の命令は両方を受け取れるようにする。因子分解（展開を遅らせる方式）は、必要になったら後で足す。

### 8.2 `agg.dense` に切り替える条件: 状態のバイト数が L2 に収まるなら

- 条件: `(キーの組の数) × (1 グループあたりの集約状態のバイト数) ≤ L2 の予算`。予算の初期値は 256KB（Zen 5 の L2 は 1 コア 1MB。ほかの作業領域のために余裕を残す）。計測で調整する。
- 対象のキー:
  - 共有辞書・PAX の辞書の列（キーの組の数は辞書の大きさの積）。
  - ゾーンマップから値域が狭いと分かる整数・日付の列（キーの組の数は値域の幅の積）。
- 条件を満たさないとき、または実行中に値域の外のキーが現れたときは、ハッシュ表（`agg.upsert`）に切り替える。値域の外は、ブロックのゾーンマップでブロックごとに判定できる。

### 8.3 CTE・導出表: 外側に展開し、展開できないものだけ実体化

- 導出表（FROM 句の副問い合わせ）と、1 回しか参照されない CTE は、**外側のパイプラインに展開する**（中間の `Relation` を作らない）。展開した中身は、外側の `relprogram` のパイプラインと状態として組み立てる。
- 複数回参照される CTE、集約や DISTINCT・LIMIT などを含んでいて外側に展開すると意味が変わる導出表は、**実体化して `scan.relation` で読む**。実体化の部分は、まず今のコード（RelationalExecutor の CTE の処理）を使い、その出力を IR のソースにする。
- これで、棚卸しで導出表を含んでいた 62 クエリ（SF100 時間の 48%）と、CTE を展開していた 29 クエリ（33%）を v0.1 の対象に入れる。TPC-H Q7・Q8・Q9（導出表を含み、DuckDB との差が大きい）も対象になる。

### 8.4 IR のテキスト表記: 読み書きできる形式にして試験に使う

- §3.5 のテキスト表記に対するパーサを用意し、「出力 → 読み込み」で元の `RelProgram` に戻る（往復で一致する）ことを保証する。
- 試験での使い方:
  1. **組み立てのゴールデン試験**: SQL → `RelProgram` のテキストを期待値ファイルと比べる。
  2. **IR の単体試験**: テキストの IR を直接インタプリタとコンパイラに通し、結果を比べる（SQL やオプティマイザを通さずに、IR の命令ごとに試験できる）。
  3. **fuzzer**: ランダムに生成した `RelProgram` のテキストを、インタプリタとコンパイル版の両方で実行して結果を比べる。往復（出力 → 読み込み）の一致も fuzzer で確かめる。
- 定数（`$` の引数）はテキストでは外から与える形にし、ゴールデンファイルには値を書かない（キャッシュのキーと同じ考え方）。

### 8.5 正規のテキスト形式と、最初の実装（2026-12-10）

ブランチ `ir/relprogram-core` に、新しい層 `ir/`（`expression` と `relational` の間。今は `common` と `type` にしか依存しない）を作った。

| ファイル | 中身 |
|---|---|
| `ir/rel_program.hpp/.cpp` | データ構造（`RelProgram`、`StateDecl`、`Pipeline`、`Inst`、`Operand` など）と、名前の表 |
| `ir/text.hpp/.cpp` | 正規のテキスト形式の出力とパーサ。エラーは `kInvalidArgument` で「行:桁: 理由」 |
| `ir/verifier.hpp/.cpp` | 検証器 |
| `ir/rel_program_test.cpp` | ゴールデン（Q1・Q3・Q6）、リテラルの往復、パースのエラー、検証器の 30 の否定の例、変異による簡易な fuzz |
| `ir/testdata/tpch_q{1,3,6}.tlir` | ゴールデンファイル（正規形そのもの） |

§5 の例はわかりやすさのための略記で、正規形は次のように平らにした。

- 命令は 1 行 1 つで `;` で終わる。入れ子の式（`(col %b.x)`、`(hash %k)`）は書かず、すべて SSA の値にする。
- 選択は明示する: 最初の選択は `%s0 = sel.all %b`。`filter.*` は第 1 引数に入力の選択を取る。
- ソースはパイプラインの見出しに書く: `pipeline p0 %b = scan.tlcs lineitem(l_shipdate: date, …) rf=[%rf on col] after p1 { … }`。
- 型や比較の種類は命令名の接尾辞にする: `mul.f64`、`add.i64.chk`、`cmp.lt`、`filter.cmp.lt`。
- それ以外の付加情報は `{key=value}`（キーの順に並べる）: `filter.range … {hi=excl, lo=incl}`、`join.probe … {kind=semi}`、`cast … {to=f64}`、`call … {fn=…, ret=…}`。
- 状態: `state g : AggTable keys=[a: str] aggs=[count];`、`state top : TopN payload=[…] limit=10 order=[3 desc, 1 asc];`。`agg.update g, %gid, 2, %v` の `2` は `aggs` の何番目か。`AggScalar` はグループ番号の代わりに `_` を書く。
- リテラル: `12`、`1.5`、`"s"`（`\"` `\\` `\n` `\t` `\xHH`）、`true`、`date(9214)`（1970-01-01 からの日数）、`f64(nan)`、`f64(-inf)`。f64 は最短の往復表記。`//` から行末はコメント。
- 往復の保証: `Print(Parse(t))` は正規形になり、`Parse(Print(p)) == p`（NaN と -0.0 はビットで比べる）。

検証器が確かめること（主なもの）:

- **ベクタの「領域」**: `Vec`・`Codes`・`Hash`・`GroupIds` は、どの `Sel` または `Matches` の上に並んでいるかを型として持つ。要素ごとの演算、`hash`、`join.build` のキー、`agg.update` の入力は、同じ領域でなければならない。
- **順序**: 状態を読む側（`join.probe`、`join.payload`、`rf.publish`、`scan.relation`）は、その状態を書くパイプラインがすべて `after` の推移的な閉包に入っていなければならない。`finalize` は、その状態を書くパイプラインより後に書く。
- 状態の種類ごとの欄、定数と列の型、`finalize` の列の数と型、状態が必ず使われること（`JoinTable` は探索される、ほかは `finalize` されるかスキャンされる）。

この実装で見つかった §5.3（Q3）の誤り: `p_li` で、`%s2` の上で取り出した `%lk` を、`%m`（一致）の上の `%od`・`%sp` と一緒に `agg.upsert` のキーにしていた。行の並びが揃っていないので、検証器はこれを拒否する。正しくは `%mk = gather %c_lk, %m` で一致の上で取り出し直す（ゴールデンの `tpch_q3.tlir` はそう書いている。一意キーの結合なら Low への下ろしでこの取り出し直しは消せる）。

まだやっていないこと: `Matches<unique>` と `Matches<multi>` の型の区別（§8.1。今は 1 種類）、`min`・`max` の結果の型（宣言に型がないので `finalize` で型を確かめていない）、`scan.relation` の試験、EXPLAIN への出力、独立した libFuzzer のハーネス。

### 8.6 参照インタプリタ（2026-12-10）

`ir/interpreter.{hpp,cpp}` は IR の意味の定義で、コンパイルしたコード（と [40](40-high-spec-v0.1.md) の圧縮のままの書き換え）は、これと同じ結果を出さなければならない。ブロックを 1 つずつ、命令を 1 つずつベクタ全体に対して実行し、状態は標準のコンテナで実装している。速さは狙っていない。

- **ソース**: `BlockSource`／`BlockCursor` の抽象を通して読む。試験では `InMemorySource` を使う。TLCS を読む実装は、この層より上（executor）に置く。
- **正確な和**: `ir/exact_sum.{hpp,cpp}` の `ExactF64Sum`（`2^-1074` を単位とする 2304 ビットの固定小数点。最後に 1 回だけ最近接偶数に丸める。足す順序や分割・併合で結果が変わらない）。`sum.f64.exact` と `avg.f64` が使う。エンジンの SUM(DOUBLE) を案 B に変える時にも、この部品を使える。

インタプリタで決めた意味（型だけでは決まらない点。変えたい場合は相談）。**f64 の比較・i64 の算術のエラー・集約・出力の順序は、2026-12-10 にエンジンの意味に合わせて変えた（§8.8）。下の表は最初の版**:

| 項目 | 決めた意味 |
|---|---|
| NULL | 比較・算術は NULL、述語は TRUE の行だけ残す、`and`／`or`／`not` は 3 値。結合のキーが NULL の行は一致しない。集約では NULL も 1 つのグループ |
| f64 の比較と等しさ | NaN は最大で NaN 同士は等しい（PostgreSQL と同じ）。-0.0 と 0.0 は等しい。キーも同じ規則で正規化する |
| i64 の算術 | `.chk` の溢れと 0 での除算はエラー出口（`kRuntimeError`）。`.chk` のない加減乗算は 2 の補数で折り返す |
| 集約 | `count(x)` は NULL 以外を数える。sum・min・max・avg は NULL を飛ばし、何も足していなければ NULL。`sum.i64` は 128 ビットで足し、最後に i64 に収まらなければエラー。`avg.f64` は正確な和（1 回丸め）を個数で割る |
| 出力の順序 | グループは最初に現れた順。TopN は指定の順序で、NULL を最大として扱い、同順位は到着順。バッファは到着順。パイプラインはテキストの順、ブロックはソースの順 |
| スキャンのランタイムフィルタ | ブロックを読み飛ばすだけなので、意味の上では無視する。`filter.rf` はキーの集合で正確に絞る |
| `agg.update` の count(*) | `AggScalar` では、`_` の代わりに選択（`Sel`／`Matches`）を渡すと、その行数を数える（検証器もこれに合わせて変えた） |

試験:

- `ir/interpreter_test.cpp`（21 件）: 正確な和（`0.1` を 10 回足すと `1.0`、`1e100 + 1 - 1e100 = 1`、最近接偶数への丸め、非正規化数、符号付きの 0、無限大と NaN、足す順序と分割・併合での不変性）、3 値論理と NULL の集約、4 種類の結合と NULL のキー、TopN の順序、エラー出口、Proxy の関数呼び出し。さらに Q1・Q3・Q6 のゴールデンを、ループで書いた独立の検算と比べる。ブロックの大きさは 1・7・1024・100000 の 4 通り。
- `ir/ir_sql_diff_test.cpp`（3 件）: 同じ小さな TPC-H のデータを SQL で tinylamb のデータベースに入れて SELECT で読み戻し、Q1・Q3・Q6 を SQL エンジンとインタプリタの両方で実行して比べる。すべて一致し、f64 の相対差は最大 3e-16（エンジンの SUM(DOUBLE) が素朴な足し算のため）。f64 は相対誤差 1e-9 で比べている。エンジンが案 B になれば 0 にできる。

### 8.7 組み立てとエンジンへのつなぎ込み（2026-12-10）

`query/tinylamb_ir_builder.{hpp,cpp}` が `SelectStatement` から `RelProgram` を作り、`query/tinylamb_ir_runner.{hpp,cpp}` が実行して結果を `Relation`（または `Executor`）として返す。

- **結合の木**: 行数の最も多い表を根（探索側）にし、ほかの表は等値結合の辺でつないだ全域木のビルド側にする。子のビルドからはランタイムフィルタを出す。木に入らない辺と、複数の表にまたがる述語は、一致の上の `keep` で絞る（残余の述語）。
- **述語**: 1 つの表だけを見る連言はその表のスキャンで絞る。複数の表にまたがる OR は、すべての枝が制約する表ごとに、その表だけの部分の OR を含意として取り出し、スキャンでも絞る（TPC-H Q19）。
- **集約の後**: HAVING・集約の上の式は、集約の結果を `RelationBuffer` に書き、2 本目のパイプラインで読む。ORDER BY と LIMIT は `TopN` にする。
- **定数**: リテラルは `$k<N>` の引数にし、定数だけの式は組み立てで畳む（同じ形の文は同じ IR になり、コンパイル済みのモジュールのキャッシュが当たる）。`EXTRACT(YEAR|MONTH|DAY …)` は `call {fn=year|month|day}`。
- **導出表と CTE**: 今は §8.3 の展開をせず、すべて `RelationBuffer` に実体化して `scan.relation` で読む（入れ子の組み立ては名前に接頭辞を付けて 1 つの `relprogram` に入れる）。CTE の本体の中で自分の名前を使うと、外側の同名の CTE か表を指す（非再帰の WITH の意味。2026-12-10 に、これを自分自身と解釈して無限に再帰する誤りを直した）。
- **つなぎ込み**: `SqlEngine::ExecuteSelect` の入口と、`relational_detail::ExecuteQuery` の入口（関数ポインタの登録。層の依存を逆にしない）。組み立てられない文、実行時に `kNotImplemented` か `kMemoryLimitExceeded` になった文は、今の経路で実行し直す。IR が有効な間は、コンパイル済みの計画のキャッシュのキーを別の名前空間にする。
- **環境変数**: `TINYLAMB_IR=interp|jit`（既定は無効）、`TINYLAMB_IR_LOG`（実行と後退の理由）、`TINYLAMB_IR_TRACE`（IR と Low のテキスト）、`TINYLAMB_IR_PROXY_TIMING`（Proxy ごとの時間）、`TINYLAMB_IR_THREADS`、`TINYLAMB_IR_CACHE_MAX_ENTRIES`、`TINYLAMB_IR_MEMORY_LIMIT_BYTES`（既定は `TINYLAMB_MEMORY_LIMIT_BYTES` の半分、なければ 8GiB）。

組み立てない形（今の経路で実行する）: EXISTS と スカラー副問い合わせ、QUALIFY、外部結合、集約の修飾（DISTINCT など）、WITH RECURSIVE、窓関数、選択リストにない ORDER BY の項、§8.8 の「例外を出しうる式」の一部。

### 8.8 エンジンの行の順序の約束に合わせる（2026-12-10 決定）

`relational_regression_test` を `TINYLAMB_IR=jit` で走らせると、エンジンは次のことを行の順序に結びつけて約束していた。IR の側をこれに合わせた（ユーザーの決定: 「エンジンに合わせる。double の和は行の順に 1 つずつ」）。

| 項目 | エンジン（＝IR の新しい意味） | 以前の IR |
|---|---|---|
| SUM(INT64) | 行の順の途中の和が 1 度でも int64 を外れたら `kIsInfinity`（`{max, 0, 1, -1}` はエラー） | 128 ビットで足し、最後の和だけを確かめる |
| SUM(DOUBLE) | 行の順に 1 つずつ足す（`{1e16, 1, -1e16, 1, …}` は 15）。有限の入力だけで和が無限大になったら `kIsInfinity` | 正確な和を 1 回丸め（`sum.f64.exact` は IR に残す） |
| AVG | 行の順の double の和 ÷ 個数（AVG(INT64) も double で足す） | 正確な和 ÷ 個数 |
| MIN・MAX（f64） | 1 つでも NaN があれば NaN | NaN を最大として比べる |
| グループの順序 | 最初に現れた順。ORDER BY の同順位もこの順（安定） | 並列では不定 |
| 述語の f64 の比較 | IEEE: NaN はすべてと順序が付かない（`<>` だけ真） | NaN を最大として比べる（ORDER BY は今も NaN を最大とする全順序） |
| f64 の算術 | 0.0 で割る、または有限の値から無限大になると `kIsInfinity` | IEEE のまま |
| 溢れと 0 での除算のエラー | `kIsInfinity` | `kRuntimeError` |
| CASE | 選ばれた腕だけを評価する | すべての腕をすべての行で評価 |
| WHERE | 寛容: ある連言が例外を出しても、別の連言がその行を落とすならエラーにしない | 連言の順に評価 |

実装:

- **連続した範囲**: ワーカーはブロックの連続した範囲を受け持ち（以前は 1 ブロックずつ取り合う）、部分状態を範囲の順に併合する。グループの順序、`RelationBuffer` の行の順、結合のビルドの連鎖の順が、そのまま行の順になる。
- **SUM(INT64) の途中の和**: 各ワーカーは自分の範囲での和と、範囲での途中の和の最小・最大（`AggAccum::isum`・`pmin`・`pmax`）を持つ。範囲 `a` の後に `b` を併合するとき、`a.isum + b.pmin`・`a.isum + b.pmax` が int64 に収まるかを確かめれば、全体の途中の和を確かめたことになる。行 0 から始まる範囲での溢れは本物のエラー。それ以外の範囲の中で int64 を外れたときは（全体では収まるかもしれないので）、プログラムを 1 ワーカーで最初から実行し直す（`kExecSumRangeOverflow`）。
- **double の和**: `sum.f64` と `avg.f64` を更新するパイプラインは 1 ワーカーで実行する（エンジンも DOUBLE の SUM・AVG は 1 ワーカーに置いている）。新しい集約の種類 `sum.f64` を足した。
- **最初のエラー**: 範囲 `k` が失敗したら、`k` より後の範囲だけを止め、前の範囲は最後まで走らせる。返すのは最も前の範囲のエラー。
- **CASE と WHERE の例外**: 組み立てで「例外を出しうる式」（列を読む算術、符号反転、CAST、関数呼び出し）を判定する。2 番目以降の WHEN の条件か、いずれかの腕が例外を出しうる CASE は組み立てない。WHERE は、例外を出しうる連言が 1 つで表が 1 つなら、それを最後に評価する（ほかの連言が落とした行では評価しない）。それ以外（2 つ以上、または複数の表）は組み立てない。腕の中の例外を遅らせて出す仕組み（エラーの旗を値と一緒に選ぶ）は今後の課題で、TPC-H Q14 はこのために今の経路で実行している。

### 8.9 試験と計測（2026-12-10）

- IR の試験: `rel_program_test` 9 件、`interpreter_test` 21 件、`compiled_program_test` 16 件（3 つのバックエンド × 1・3 スレッドで、範囲をまたぐ SUM の溢れ、1 ワーカーでの実行し直し、double の行の順の和、グループの順序を確かめる件を追加）、`ir_sql_diff_test` 4 件（エンジンとの差分 22 例。グループの順序と同順位の例を追加）。すべて通る。
- 既存の試験を `TINYLAMB_IR=jit` で: `relational_regression_test` は 339 件中 20 件、`query_test` は 267 件中 21 件が落ちるが、`query_test` のうち 13 件は IR なしの master でも落ちるもの。残りはすべて EXPLAIN の文字列、実行時のカウンタ（`hash_joins=1`、`dictionary_aggregations=1` など）、作られる列ストアの種類を確かめるもので、IR が別の実行器で走るために落ちる。結果の値とエラーの種類の違いは 0 件（直す前は 15 件あった）。IR なしでは、どちらも master と同じ件数。
- TPC-H SF1（thunder、16 スレッド、2 回目の計測、ms）: 22 問すべて結果が一致。

| | Q1 | Q3 | Q6 | Q10 | Q12 | Q18 | Q19 | Q21 | 合計 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 今の経路（12-10 昼の計測） | 6.7 | 12.3 | 2.3 | 16.8 | 6.2 | 21.6 | 2.6 | 9.7 | 216 |
| IR（jit、12-10 夜） | 200 | 33.6 | 12.9 | 163 | 99.8 | 606 | 350 | 1438 | 3300 |

  12-10 夜に今の経路を測り直すと Q3 1.9 秒・Q5 1.5 秒など大きくぶれた（マシンのスワップが埋まっていた）。比べるのは 12-10 昼の値にした。Q1 が 12-10 昼の 65ms から遅くなったのは、double の和で 1 ワーカーになったため。
- 遅い所（Proxy の時間）: Q21 は `agg.upsert` 2.9 秒・`join.build` 0.7 秒、Q18 は `agg.upsert` 0.9 秒、Q12 は `join.build` 0.9 秒。メモリの計量器の共有のアトミックな加算を、スレッドごとにまとめて足すように変えた（1MiB ごと）。

### 8.10 2 回目の改善（2026-12-11）

8.10 の初版に挙げた 6 項目を順に行った（ユーザーの指示: 「SUM(DOUBLE) は正確性にこだわらない。6 つを順次行う」）。

| 項目 | やったこと |
|---|---|
| double の和の並列化 | `sum.f64`・`avg.f64` のパイプラインを 1 ワーカーに固定するのをやめた。範囲ごとの部分和を範囲の順に足す（行の順の 1 つずつの和とは丸めだけ違う）。SUM(INT64) の途中の和の確認と、グループの順序の約束はそのまま |
| 範囲の負荷の偏り | ワーカー数 × 4 の連続した塊に分け、空いたワーカーが次の塊を順に取る。塊ごとの部分状態を塊の順に併合する（§8.8 の約束は塊の単位で成り立つ） |
| 併合の並列化 | 2 万グループを超える集約表は、キーのハッシュで 64 区画に分けて並列に併合する（各区画は自分のグループだけを塊の順に畳み込む）。後で書くパイプラインがない状態は、並べ直さず「塊ごとの状態＋最初に現れた印」のまま持ち、`finalize` がその順に読む。`AggAccum` を約 176 バイトから約 80 バイトに縮めた（min・max の値は文字列の領域を指す、正確な和はポインタ） |
| `RelationBuffer` | `finalize` で集約表から型のまま列に書く。`scan.relation` は列をそのまま見る（`Datum` の行を作らない） |
| インライン化 | 整数キー 1 つの `agg.upsert`（生成コードで開番地法の表を引き、新しいキーの行だけを行の順に Proxy へ渡す。Low に論理右シフトを足した）、文字列の `gather`（`string_view` の 2 語の複写）、文字列と定数の `=`・`<>`（長さ、次にバイト）。`join.build`・`join.probe` は計測で 1 クエリあたり 20ms 未満だったので Proxy のまま |
| CASE の腕の例外 | 算術に省略可能な第 3 オペランド（bool のマスク）を足した。マスクが TRUE でない行は NULL になり、決して例外を出さない。組み立てで、各腕とそれより後の条件の算術に「その腕に来る行」のマスクを付ける。CAST・関数・剰余など、マスクできない式が腕にあるときだけ今の経路に回す |
| WHERE | 例外を出しうる連言が 1 つなら、表が複数でも、すべての結合と他の連言の後（最後の残余の述語）で評価する。2 つ以上は今の経路 |
| LIKE | 定数のパターンの `LIKE`・`NOT LIKE` を `call {fn=like}` にした（エンジンと同じ `EscapedLikeMatch`）。照合順序つきの列はもともと組み立てない |
| 圧縮列 | TLCS の辞書符号化された文字列は、符号と辞書もブロックと一緒に渡す。`filter.cmp`・`filter.range`・`filter.in`・`filter.rf` は辞書の項目ごとに 1 回だけ判定し、行は符号で表を引く。試験用の `InMemoryTypedSource` も 255 種類以下の文字列を辞書符号化して渡すので、すべての試験がこの形を通る。整数の符号化（FOR・BitPack・ALP）の上での直接の判定は、`DecodeBlockColumns` が符号化を隠しているためまだ |
| 不具合 | `INT64 / INT64` を整数の除算にしていた（エンジンは FLOAT64）。CASE の腕が IR で走るようになって `relational_regression_test` で見つかった。定数の畳み込みで 0 除算や無限大になる場合は組み立てない |

試験: IR の試験は `compiled_program_test` 19 件（並列の併合、文字列の比較、マスクつき算術を追加）、`ir_sql_diff_test` のエンジンとの差分は 28 例（LIKE、CASE の腕の 0 除算、結合をまたぐ例外を出しうる WHERE、整数の除算を追加）。`relational_regression_test` と `query_test` を jit で走らせて残る失敗は、EXPLAIN の文字列とカウンタを確かめるものだけ（それぞれ 22 件と、master でも落ちる 13 件を除く 8 件）。

計測（evo-x2、16 スレッド、2 回目の計測、ms。22 問すべて結果が一致）:

| | Q1 | Q3 | Q5 | Q9 | Q10 | Q12 | Q14 | Q18 | Q21 | 合計 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| SF1 今の経路 | 9.6 | 2102 | 1709 | 46 | 17 | 206 | 173 | 29 | 7.1 | 4.5 秒 |
| SF1 IR | 48 | 19 | 26 | 119 | 91 | 93 | 14 | 72 | 253 | 1.0 秒 |
| SF30 今の経路 | 63 | 39384 | 25270 | 187 | 260 | 5801 | 2614 | 171 | 93 | 75.3 秒 |
| SF30 IR | 292 | 205 | 322 | 1571 | 717 | 1244 | 131 | 791 | 1696 | 9.1 秒 |

- 今の経路の Q3・Q5・Q12・Q14 が遅いのは、このデータベースのファイルでは master の Release ビルドでも同じ（thunder で確かめた）。12-10 昼、コピーした直後の最初の計測では Q3 は 12ms だった。データベースの状態で今の経路の計画が変わるらしく、原因はまだ調べていない。合計の比はこの 4 問に左右されるので、問ごとに見ること。
- SF30 は 12GB の上限で、IR は落ちずに 22 問を終えた（12-10 の版はメモリ不足で落ちた）。
- IR が負けているのは Q1・Q9・Q10・Q18・Q21 など。Q21 は 150 万グループの集約が 2 つ、Q1 は文字列 2 列の複合キーの `agg.upsert`（Proxy）が主な時間。
- 今の経路に後退した文（Q17・Q22 など）が IR を有効にすると遅くなる場合がある（Q22 は SF30 で 23ms → 184ms）。導出表などの一部だけが IR で走るためと思われる。

### 8.11 残っていること

1. **性能**: (a) 文字列を含む複合キーの `agg.upsert` を辞書の符号で引く（Q1 は `agg.dense` に組み立てる）、(b) 整数の符号化の上で直接判定する（PAX の符号化を TLCS の読み出しから見えるようにする）、(c) 大きな集約での `AggAccum` の列ごとの配置、(d) 一部だけ IR で走る文が遅くなる原因の調査。
2. **対応範囲**: 選択リストにない ORDER BY の項、EXISTS・スカラー副問い合わせ・IN 副問い合わせ、外部結合、DISTINCT 集約、窓関数、`SUBSTR` などの関数、2 つ以上の例外を出しうる WHERE の連言、§8.3 の展開。
3. **調査**: このデータベースで今の経路の Q3・Q5・Q12・Q14 が遅くなった原因。

### 8.12 3 回目の改善（2026-12-11 未明、ユーザー就寝中に §8.11 を上から実施）

| 項目 | やったこと |
|---|---|
| 文字列キーの集約（§8.11 1(a)） | 辞書符号化された列から集めた文字列の vector は、符号（`SlotRec::aux`）と辞書（`SlotRec::dict`）を持つ。文字列キーの `agg.upsert` は、符号の組から引く小さな表（6 万 5 千セルまで）を置いてからハッシュ表を引く。辞書符号化された列のブロックは行ごとの `string_view` を作らない（集める時に辞書から引く） |
| 割り当ての無駄 | `Worker` のスロットの配列と文字列の領域を、ゼロ埋めせずに確保する（Q1 で `memset` が時間の 2 割だった）。文字列の領域は 4KiB から倍々で 1MiB まで |
| ゾーンマップ（§8.11 1(b) の一部） | パイプラインの最初の選択がただ 1 つの整数・日付の `filter.cmp`／`filter.range`（定数）に使われるとき、ブロックの [最小, 最大] で成り立たないブロックは読まない。整数の符号化の上での直接の判定は、まだ |
| ランタイムフィルタ | 整数キー 1 つの結合では、結合の鍵の索引をそのまま使う（別のハッシュ表を作らない。Q12 で 44ms → 0ms） |
| `finalize` | 集約表から `RelationBuffer` へ、よく使う種類は `Datum` を作らずに書く |
| 文字列の比較 | 辞書符号化された vector との `=`・`<>` は、生成コードで辞書の項目ごとに 1 回比べ（`PipelineCtx::scratch`）、行は符号で引く。`LIKE` は定数のパターンを 1 ブロックに 1 回だけコンパイルし、辞書符号化された vector では項目ごとに 1 回だけ判定する |
| IN 副問い合わせ（§8.11 2） | 相関のない `x IN (SELECT y …)`（WHERE の連言）を半結合にした。副問い合わせを実体化し、結合の木の葉（`join.probe {kind=semi}`）として足す。そこからランタイムフィルタも出る |
| 調査（§8.11 3） | 今の経路の Q3 などが遅いのは、データベースの状態ではなく、ハッシュ結合のメモリの割り当て（`op_budget=64MB`）が足りずにビルド側を書き出している（`spill_bytes=132MB`、`skipped=build_spilled`）ため。12-10 昼はマシンのメモリに余裕があった。一部だけ IR で走る文が遅くなる件（evo-x2 の SF30 の Q22）は、thunder の SF30 では再現しなかった（Q22 47ms 対 48ms） |

### 8.13 3 回目の改善の続き（2026-12-11 未明）

| 項目 | やったこと |
|---|---|
| 相関のある `[NOT] EXISTS` | 副問い合わせが基本表だけで、相関が `内側の列 = 外側の列`（いくつでも、外側は 1 つの表）のとき、半結合（`NOT EXISTS` は反結合 `kind=anti`）にする。内側だけの連言は内側に残す。内側が 1 つの表で外側と名前がぶつからないときは、その表をそのまま葉として結合し（連言はその走査のフィルタ）、何も実体化しない。そうでなければ、相関の列を出力する文に書き換えて実体化する。反結合はランタイムフィルタを出さない |
| `NOT IN (SELECT …)` | 新しい結合の種類 `anti_null`：ビルド側に NULL のキーが 1 つでもあれば何も通さない、ビルド側が空なら全部通す、それ以外はキーが NULL でなく一致しない行を通す。両側が NOT NULL と分かるときは普通の `anti`。`JoinState::null_keys` でビルドで飛ばした NULL を数える |
| スカラー副問い合わせ | 相関がなく、GROUP BY・HAVING のない集約 1 つ（必ず 1 行）を、WHERE・結合条件・選択リストで使えるようにした。実体化して 1 行の葉にし、キーなしで結合する（`ZeroKey`：両側とも定数 0 の vector をキーにする。`call` や新しい命令は要らない） |
| `SUBSTR` / `SUBSTRING` | 開始と長さが NULL でない整数の定数で、長さが負でないとき。`call {fn=substr, ret=str}`。エンジンと同じく、UTF-8 の継続バイトでないバイトを 1 文字と数える（負の開始は末尾から）。生成コードからは代理実装で、結果は入力の文字列への view（コピーしない） |
| 選択リストにない ORDER BY の項 | 隠し列として `topn` に入れて並べ、`RelationBuffer` に書き出してから、選択リストの列だけを写すパイプライン（`drop`）で出力へ。集約のある文では、HAVING と同じフックで集約・グループキーを読む |
| `COUNT(DISTINCT x)` | すべての集約が同じ `COUNT(DISTINCT x)` のとき、(キー, x) で集約する派生表と、それをキーで数える外側の文に書き換える。Q16 と Q21 では今の経路より遅かった（Q21 174ms → 769ms。(l_orderkey, l_suppkey) の組がほぼ行数だけある）ので、`TINYLAMB_IR_DISTINCT_REWRITE` を立てたときだけ |
| 結合の索引 | 13 万行以上の結合表の索引を、スロットの範囲（64 個）ごとに並列に作る。範囲を越える探索だけ後で 1 本で入れる。連鎖の順（ビルドの順）は 1 本で作るのと同じ（`IntKeyTable.ParallelBuildMatchesSerial`）。Q4 28ms → 19ms、Q9 77ms → 62ms |
| 半結合・反結合の表 | 半結合・反結合からしか引かれない結合表（ペイロードなし）では、直前と同じキーを入れない（`JoinState::set_only`）。lineitem の l_orderkey のように並んだキーで効く |
| 試して既定では切ったもの | 前の範囲の群の数で次の範囲の集約表を先に確保する（`TINYLAMB_IR_GROUP_HINTS`）。ゼロ埋めの確保が伸ばし直しより高くつき、Q18・Q19・Q21 が 1〜3 割遅くなった |

SF1・thunder・16 スレッド：22 問すべて今の経路と一致。Q4（EXISTS）と Q22（SUBSTR・スカラー副問い合わせ・NOT IN）は全部 IR で走るようになった。ただ Q4 は 19ms（今の経路 6ms）、Q22 は 20ms（4ms）で、どちらも大きいビルド側（lineitem・orders）から表を作るのが重い。小さい外側から表を作り、大きい側で引いて印を付ける結合（mark join）が要る。

まだ残っていること：
- 外部結合（Q13）。Q13 の IR の部分（orders を o_custkey で集約）は群が 10 万あり、範囲ごとの部分集約を合わせるのに 10ms かかる（1 群あたりのキャッシュミス）。群の多い集約は、範囲ごとではなく、キーのハッシュで先に分ける作りが要る
- 相関のあるスカラー副問い合わせ（Q2・Q17・Q20）、ウィンドウ、QUALIFY
- WHERE の上げうる連言 2 つ以上、§8.3 のインライン展開

### 8.14 3 回目の改善の続き 2（2026-12-11 昼）

| 項目 | やったこと |
|---|---|
| 小分けの実行 | ブロック（TLCS は 3 万行ほど）を 4096 行ずつに分けて生成コードを呼ぶ（`TINYLAMB_IR_BATCH`、0 で切る）。列の `ColRec` を区間の先頭からの view にずらし、スロットは区間ごとにやり直す。中間の vector がキャッシュに収まる。Q1 31ms → 16ms、Q19 40ms → 11ms |
| ブロックを分けた範囲 | ブロックが少ない表（customer は 5 ブロック）は、1 ブロックを行の範囲に分けて範囲（チャンク）にする（1 つは 8192 行以上）。`TypedScan::TotalRows` を足した。Q10 54ms → 36ms |
| TopN の finalize | 行番号を列の上で並べ（同順位は行番号＝安定ソートと同じ）、残す行だけ `Datum` にする。Q10 の `finalize out` 17ms → 0 |
| 群の多い集約は今の経路へ | 1 つの基本表の列での GROUP BY で、統計の異なり数が 5 万を超えるときは IR にしない（`TINYLAMB_IR_MAX_GROUPS`）。範囲ごとの部分集約を合わせるのが全体より高くつく（Q21 160ms 対 15ms、Q18・Q13 も）。今の経路は Q21 の `COUNT(DISTINCT)` を最小・最大に書き換えて速い |
| `filter.rf` を生成コードで | 整数列のランタイムフィルタは、公開された結合の索引（`IntKeyTable` の配置、`RfRec`、`PipelineCtx::rfs`）を生成コードで引く。整数の表がないときは全部通す（フィルタは行を減らすだけなので正しい） |
| 兄弟のランタイムフィルタ | 同じ親の列で結合する兄弟がランタイムフィルタを出していれば、その表の走査にも掛ける（Q9 の partsupp を part の `ps_partkey`）。自前のフィルタを持つ 1 キーの兄弟が先に走るよう、兄弟を並べ替える |
| 親のキーで子を減らす | 半結合の葉に加え、50 万行以上の内部結合の子でも、親の行が少ししか残らない見込みのとき（親と兄弟のフィルタの選択率を統計で見積もって 0.15 以下、親の方が小さければ 0.5 以下）、親を先に一度走らせてキーの表を作り、子の走査をそのランタイムフィルタで減らす。Q12 32ms → 13ms、Q9 40ms → 31〜36ms |
| 命令の融合（一部） | 同じ状態・同じ群 id の続く `agg.update` は 1 本のループにまとめる。数値の要素ごとの命令と数値列の `gather` で、読み手が生成コードの要素ごとの命令と集約の更新だけのものは、値を書かずに読み手のループの中で計算する（ループの添字ごとに 1 回、メモ）。Q1 の価格 × (1 − 割引) × (1 + 税) から SUM までが 1 本のループになる。エラーの検査は行ごとの順になる（今の経路と同じ）。`TINYLAMB_IR_NO_FUSE` で切れる。Q1 16ms → 13.6ms |
| `join.probe` を生成コードで | 内部・半・反結合で、キーが整数 1〜4 列、作った表のキー（複数列ならキーのハッシュ）に重複がないとき（`JoinState::unique`、`JoinRec`）、探索を生成コードで行う。複数列はハッシュ（`ColumnsKeyHash` と同じ式）で引き、行のキーを比べる。重複があれば代理実装を呼ぶ。Q9 の lineitem の探索の代理実装の呼び出しがなくなった |
| 群の数の見積もり | SF30 の fixture の統計は異なり数が 4096 で頭打ちだった（l_orderkey も s_nationkey も 4096）。異なり数が 1024 の倍数で行数の 64 倍以上あるとき、整数列のヒストグラムのバケットごとに min(値の範囲, 行数) を足して上限にする。SF30 の Q21 1370ms → 78ms（今の経路 98ms）、Q18 551ms → 183ms |

SF1・thunder・16 スレッド（測定パスの合計、他のエージェントの負荷あり）：0.7 秒 → 約 0.3 秒。22 問すべて一致。今の経路（同じ機械）は Q3・Q5・Q12・Q14 で書き出しが起きて 4.3 秒だが、ほかの問いは今の経路の方が速いものが多い：

| | IR | 今の経路 |
|---|---:|---:|
| Q1 | 15 | 6〜7 |
| Q9 | 31〜37 | 31 |
| Q10 | 23〜27 | 18 |
| Q13 | 32（今の経路で走る） | 30 |

evo-x2（16 スレッド、測定パス、今の経路は v3 の測定）：

| | 今の経路 | IR（12-11 未明 v2） | IR（12-11 昼 v6） |
|---|---:|---:|---:|
| SF1 合計 | 4.6s | 1.0s | 0.3s |
| SF30 合計 | 79.1s | 9.1s | 2.6s |

SF30 で IR が今の経路より遅いもの：Q4 92 対 37、Q9 385 対 175、Q15 130 対 61、Q17 92 対 14（単独で走らせると 15ms。組の中で走らせたときだけ遅い。列のキャッシュの追い出しを疑っている）、Q18 194 対 158、Q1 76 対 63。

IR の残りの課題：生成コードはまだ、フィルタ・結合の探索・グループの引き当てで命令ごとにループを回して中間 vector を書く（Q1 の時間の 8 割が生成コード）。選択ベクトルをまたいだ融合と、集約の累積値をレジスタに置くこと（今は毎行メモリを経由）が次。

### 8.15 表現力のカバレッジを広げる（2026-12-12）

IR にしなかった理由（fallback）を上から IR にした。TPC-DS SF0.1（q72 を除く 98 問）・TPC-H SF1、どちらも今の経路と結果がすべて一致。

| | すべて IR | 一部 IR | IR なし |
|---|---:|---:|---:|
| TPC-DS（この回の前、q72 を含む 99 問） | 6 | 35 | 58 |
| TPC-DS（この回の後） | 51 | 31 | 16 |
| TPC-H（前） | 13 | 3 | 6 |
| TPC-H（後） | 14 | 5 | 3 |

言語として足したもの：

| 項目 | IR での形 |
|---|---|
| ウィンドウ関数 | 状態の型 `Window`。行は `buffer.append` で入れ、`finalize` で (partition, order) に安定ソートし、関数ごとに 1 列足して `RelationBuffer` に出す。`state w : Window payload=[…] partition=[0, 1] order=[2 asc] funcs=[rank, sum(3) range, avg(4), lag(5, 1)]`。関数は `row_number` `rank` `dense_rank` `count` `sum` `avg` `min` `max` `lag` `lead`。集約のフレームは区画全体（既定）、`range`（同順位の終わりまで＝ORDER BY 付きの既定）、`rows`（現在行まで）。計算は `ir/window.cpp` で、参照インタプリタとコンパイル実行で共有 |
| `is_null` | 要素ごとの命令 `%v = is_null a`（bool、NULL にならない）。`IS [NOT] NULL` を残差（外部結合の後など）で書くため |
| `join.probe kind=left` | 組み立てが出すようにした（実行側は前からあった）。外れた行の payload は NULL |

組み立て（`query/tinylamb_ir_builder.cpp`）で足したもの：

| 項目 | やり方 |
|---|---|
| UNION ALL | 枝ごとに部分の組み立てで同じ `RelationBuffer` に追記。読み手は全部の枝の書き手を `after` に持つ（`Src::writers` を複数に） |
| UNION DISTINCT・集合演算の ORDER BY / LIMIT | `SELECT [DISTINCT] c… FROM (同じ集合を全部 UNION ALL で) ORDER BY … LIMIT …` に書き換える。順序の整数は結果の列の番号として扱う |
| INTERSECT / EXCEPT（DISTINCT、同じ種類の連なり） | 枝に印の列（`__t0…`）を足して UNION ALL し、全列で GROUP BY、`HAVING SUM(__ti) > 0`（EXCEPT は先頭だけ > 0、ほかは = 0）。グループ化は NULL どうしを等しく扱うので集合演算の意味になる |
| LEFT JOIN | 右の表は ON の自分だけの条件で build を絞り、ON の等号 1 組（左の 1 つの表と）を結合キーにする葉。ランタイムフィルタで親を絞らない。WHERE でその表を読む条件は結合の後の残差にする。WHERE の条件が NULL を通さない（比較・算術を通って NULL になる列を読む）なら内部結合に戻す |
| ウィンドウの組み立て | 窓関数を `$winN` 列に置き換え（既存の `ExtractWindowCalls`）、窓の引数・PARTITION・ORDER と、窓のまわりの式の窓を含まない部分を内側の文の隠れ列（`__hN`）にする。内側の文→`Window` 状態（PARTITION / ORDER が違えば状態を連ねる）→外側の文（選択リスト、QUALIFY を WHERE、ORDER BY、LIMIT）。ORDER BY / QUALIFY の別名は選択リストの式に置き換える |
| `*` / `t.*` | FROM の表の列に展開 |
| GROUP BY ()（ROLLUP の空の組） | キーなしの集約にする（集約がなければ今の経路） |
| 1 行の導出表・小さな表との直積 | 集約だけの導出表（行は高々 1）と、統計で 4096 行以下の表は、キーなし（`ZeroKey`）の結合で根につなぐ |
| OR の共通因子 | `(A AND B) OR (A AND C)` から A を外に出す（Q13・Q48 の結合キー）。比較・算術・列・定数だけの項に限る（`ToString` は副問い合わせを `(...)` と略すので、それで比べると別の EXISTS を同じとみなす。q10 で一度間違えた） |
| COALESCE / IFNULL、ABS | `coalesce` の連なり。ABS は `CASE WHEN x < 0 THEN -x ELSE x END` にする（INT64_MIN の符号反転は CASE の腕としてマスクされる） |
| 日付と文字列の比較 | `d_date BETWEEN '2000-01-27' AND …` の `YYYY-MM-DD` の文字列定数を日付の定数にする |

見つけて直した不具合：

- 複数列キーの `join.probe` を生成コードで行う経路が、作った表が空のとき `kcols`（ヌルポインタ）を読んで落ちた（q93）。空の表は代理実装に回す（`exec::JoinRec` を作らない）。
- 入れ子の CTE が同じ接頭辞（`c0_`）を取り、状態の名前が重なった。番号を先に取る。
- 調べるための切り替え：`TINYLAMB_IR_BACKEND=low|proxy`（Low インタプリタ／インライン化なし）、`TINYLAMB_IR_NO_INLINE_PROBE`。

残っている主な理由（TPC-DS）：相関のあるスカラー副問い合わせの形（9）、集約の修飾（DISTINCT など、8）、外部結合の残り（RIGHT / FULL、複数の表への ON、7）、例外を出しうる WHERE の条件が 2 つ以上（6）、`stddev_samp` などの集約関数（6）、ROLLUP の枝の定数比較（6）。

`TINYLAMB_IR=jit` での単体試験：`query_test` の失敗 25（IR なしで 13）、`relational_regression_test` 37（IR なしで 0）。増えた分はどれも実行計画の形や今の経路の計数器（`grouped_join_fusions=1` など）を確かめる試験で、結果の誤りではない（結果を見る 3 件、GROUP BY () だけの文・`*` の列名・集合演算の ORDER BY 1 は直した）。

### 8.16 言語の決定 3 つ（2026-12-13）

§8.15 の後にユーザーと決めたこと：(1) ウィンドウは並べ替えを独立させた形に作り直す、(2) 結合のキーに null-safe な比較を足す、(4) 例外を出しうる WHERE の条件は今の経路の寛容な意味を IR で再現する（条件ごとにマスクする方式）。

**(1) `Sort` 状態と `win` 命令（§8.15 の `Window` 状態は廃止）**

```
state srt : Sort payload=[o0: i64, o1: i64, o2: f64] order=[0 asc, 1 desc] partition=[0];
pipeline wp %b = scan.sorted srt(o0: i64, o1: i64, o2: f64) after … {
  %s0 = sel.all %b;
  …gather…
  %w5 = win %s0, [], [%g2], [%g4] {fn=rank};
  %w6 = win %s0, [%g6], [%g2], [%g4] {fn=sum, frame=rows};
  %w7 = win %s0, [%g6], [%g2], [%g4] {fn=lag, offset=2};
  …
}
```

- `Sort`：行は `buffer.append`（または finalize）で入れる。`order` の先頭は `partition` の列（昇順）でなければならない。
- `scan.sorted`：`Sort` の行を `order` の順（安定）に、区画を割らないブロック（およそ 4096 行、区画がそれより大きければ 1 ブロック）で読む。ブロックは並列に走り、出力はブロック順に合わさる。ブロックを行の範囲に分けること・小分け実行（`TINYLAMB_IR_BATCH`）はしない。
- `win %d, [x], [p…], [o…] {fn=…, frame=…, offset=…}`：`%d` は `scan.sorted` のパイプラインの `sel.all`（検証器が確かめる。フィルタの後の領域では区画が欠けるので使えない）。`p` が変わるところで区画、`o` が変わるところで同順位が切れる。関数・フレームは §8.15 と同じ。結果は普通のベクタで、後ろのフィルタ（QUALIFY）・射影・追記と同じパイプラインで続けられる。
- 組み立て：PARTITION / ORDER ごとに `Sort` →（`scan.sorted` のパイプラインで `win` を計算して全列を次へ渡す）→ … → `RelationBuffer` → 外側の文。並べ替えは実行時に `Sort` の列をその場で並べ替える（`Runtime::SortedStarts`）。`win` は今は代理実装（`ComputeWin`、`ir/window.cpp`、インタプリタと共有）。TopN / ORDER BY を `Sort` に寄せること、`win` の生成コード化、外側の文との融合は次。

**(2) null-safe な結合キー**

- `JoinTable` の `null_equal=[i…]`：その位置のキーでは NULL が NULL と一致する（IS NOT DISTINCT FROM）。ほかのキーの NULL は今まで通り一致しない。キー列のハッシュと比較（`ValueEqual`）はもともと NULL どうしを等しく扱うので、作る側・引く側で「NULL のある行を捨てる」判定をキーごとにしただけ。整数 1 列の速い表（`int_key`）と、生成コードでの探索は使わない。ランタイムフィルタ（NULL を落とす）はこの結合には掛けない。
- 組み立て：`a IS NOT DISTINCT FROM b`（2 つの表の列）を結合キーにする。INTERSECT / EXCEPT（DISTINCT）は、各枝を実体化し、先頭の枝に残りを全列の IS NOT DISTINCT FROM で半結合（INTERSECT）／反結合（EXCEPT）してから DISTINCT にする。§8.15 の「印の列＋UNION ALL＋HAVING」より実体化が少ない。FLOAT64 の列があるときは今の経路。

**(4) WHERE の寛容な評価：try 区間**

```
%e = try.begin %s;      // %s の行ごとの「例外が出た」印
%v = div.f64 %a, %b;    // 例外の代わりに NULL、%e の行に印
try.end %e;
…
raise.if %c;            // %c の行があれば、捕まえた最初の例外を出す
```

- 例外を出しうる条件が 2 つ以上あるとき、組み立てはそれらを結合の後（根のパイプライン、ほかの条件と残差の後）にまとめ、条件ごとに try 区間で評価する。行は「どの条件も例外なく TRUE」で通り、「例外なく FALSE / NULL を返した条件が 1 つもなく、どれかが例外を出した」ときだけ例外を出す（`EvaluateConjunctsTolerant` と同じ規則）。条件が 1 つのときは今まで通り最後に評価する。
- 区間の中の命令は融合しない。例外を出しうる命令（算術・CAST）は代理実装に回し、代理実装が行ごとに捕まえる。
- 今の経路との差：TLCS の表を読む今の経路は、この規則より厳しく例外を出すことがある（`WHERE 100 / (o_custkey - 7) > 1 AND o_custkey * 1 <> 7` は今の経路では division by zero、IR は 997 行）。§8.17 で規則の方を書き直し、どちらも規則に合うことにした。

**ついでに足したもの**

- `in x, $k…`：定数の列への SQL の IN（x が NULL なら NULL、外れて定数に NULL があれば NULL）。長い IN（8 個以上）を比較の OR の連なりにしていたため、TPC-DS Q8（400 個）が LLVM のコンパイルに 20 秒かかっていた。
- 文法の黄金テスト `ir/testdata/language_v2.tlir` と、検証器の規則のテスト（`SortWindowAndTryRules`）。

TPC-DS SF0.1（98 問）：すべて IR 56、一部 27、なし 15（§8.15 の後は 51 / 31 / 16）。TPC-H SF1：14 / 5 / 3。どちらも今の経路と全問一致。

### 8.17 WHERE の例外の規則（2026-12-13 決定）

§8.16 で見つかった差（今の経路の TLCS の走査は、別の条件が落とす行の例外も出す）を受けて、規則を「必ず守ること」と「実装に任せること」に分けた。WHERE（と内部結合の ON）の条件 `c1 AND … AND cn` について：

1. 結果は常に正しい。返す行は、すべての条件が TRUE になる行だけ。
2. どの行でもどの条件も例外を出さないなら、文は成功する。
3. ある行である条件が例外を出し、その行を例外なしに FALSE / NULL で落とす条件がほかに 1 つもないなら、文は失敗する（本物の例外は握りつぶさない）。
4. ある行である条件が例外を出し、別の条件がその行をきれいに落とすなら、文が成功するか失敗するかは実装による。評価の順番、条件を押し下げる先、計画の形で変わってよい（成功するときも 1 は守る）。
5. 失敗させたくない書き手は、例外の起きる式を `CASE` / `IF`（選ばれた腕しか評価しない）でくるむか、`SAFE.` 付きの関数を使う。

- 今の経路の `EvaluateConjunctsTolerant` は 4 の中で一番許す側の実装、TLCS の走査で条件を単独で評価して例外を出すのも 4 の範囲。IR の try 区間（§8.16）も 4 の範囲で、許す側を取っている。
- 4 があるので、IR は例外を出しうる条件を走査まで押し下げてもよい（今はしていない。try 区間の命令の生成コード化と合わせて次の候補）。
- 試験：`ir_sql_diff_test` の `RaisingWhereFollowsTheRules` が、3 の文は今の経路でも IR でも失敗すること、4 の文は失敗するか、`CASE` でくるんだ形と同じ行を返すことを確かめる。`ir_compare.py` は片方だけが失敗した問いを `ERROR-vs-ROWS` として分けて出す（4 なら許される。手で確かめる）。
- コード：`executor/detail/scan_filter.hpp` の `EvaluateConjunctsTolerant` の注釈を 1〜5 に書き直した。

### 8.18 カバレッジの続き（2026-12-13 未明）

| 項目 | やり方 |
|---|---|
| 定数の比較・論理の畳み込み | 定数だけの比較・AND / OR / NOT / IS NULL はエンジンの評価で BOOL の定数にする。ROLLUP の枝では `GROUPING(x)` が定数になるので、`GROUPING(i_class) = 0` が畳まれる。CASE の条件が定数なら、FALSE / NULL の腕を落とし、最初の TRUE の腕で決める |
| GROUP BY の別名 | `GROUP BY brand`（列ではなく選択リストの別名）は、その項目の式にする |
| `CAST(x AS DATE)` | x が日付ならそのまま（文字列の定数は畳み込みで日付になる） |
| ORDER BY のない LIMIT | GROUP BY のない集約（1 行）に `LIMIT n`（n ≥ 1）なら、そのまま |
| UPPER / LOWER / CONCAT / ROUND | `call` の関数に足した。UPPER / LOWER はエンジンの Unicode の大文字小文字、ROUND はエンジンの評価器を行ごとに呼ぶ |
| 相関のあるスカラー副問い合わせ | `x op (SELECT f(AGG(y)) FROM t WHERE t.k = outer.k AND p(t))` を、相関キーで GROUP BY した導出表との結合にする（`… FROM …, (SELECT t.k AS __k0, f(AGG(y)) AS __v FROM t WHERE p(t) GROUP BY t.k) __sq0 WHERE x op __sq0.__v AND outer.k = __sq0.__k0`）。群のない外側の行は結合で落ちる。副問い合わせの値が NULL なら比較も行を落とすので同じ。0 を返す COUNT のときは今の経路 |
| 行数の決まらないスカラー副問い合わせ | `(SELECT x FROM … WHERE …)`、`(SELECT DISTINCT x …)` は `SELECT MIN(__x), COUNT(*) FROM (…)` にし、値を読むところで `raise.if (count > 1) {msg=Scalar_subquery_produced_more_than_one_row}` を出す。`raise.if` に `msg`（識別子、`_` は空白として読む）を足した |
| 式の中の EXISTS | `EXISTS(a) OR NOT EXISTS(b)` のような、式の中の相関 EXISTS は、副問い合わせの相関キーの DISTINCT への LEFT JOIN にし、EXISTS を `__e0.__k0 IS NOT NULL`（NOT EXISTS は IS NULL）にする。条件そのものが [NOT] EXISTS なら今まで通り半結合・反結合 |
| COUNT(DISTINCT x) | 2 段の集約への書き換えを既定で入れた（`TINYLAMB_IR_NO_DISTINCT_REWRITE` で切る）。ほかの集約は (キー, x) の群ごとの部分集約に分ける：SUM → SUM の SUM、COUNT → SUM（群がなければ 0）、MIN / MAX → MIN / MAX、AVG → SUM / COUNT（COUNT が 0 なら NULL）。元の GROUP BY に群が多いという見積もりなら書き換えない（TPC-H Q21 の 170 万群） |
| 集合演算の列が全部 NULL | すべての枝で NULL の列は INT64 にする |

TPC-DS SF0.1（98 問）：すべて IR 81、一部 12、なし 5（§8.16 の後は 56 / 27 / 15）。TPC-H SF1：16 / 3 / 3。どちらも今の経路と全問一致。

気づいたこと：
- `ROUND(SUM(x) / 7.0, 2)` のような、集約を関数でくるんだ選択リストや、COUNT(DISTINCT) と他の集約を混ぜた単純な文は、今の経路が IR のフックの前に別の経路（GROUP BY の速い経路）で処理し、IR には来ない。TPC-DS の文は来る。
- 計測は thunder が他の作業（32 並列のビルド・試験、load average 50〜60）で埋まっていたので取っていない。COUNT(DISTINCT) の書き換えを既定にしたことで TPC-H Q16 が IR になった（静かなときに測り直す）。

### 8.19 次の決定 6 つ（2026-12-13 朝）

決めたこと：

1. FULL / RIGHT 外部結合は、JoinTable に「マッチした」ビットを持たせ、探索が終わった後にマッチしなかった構築側の行を流す source を足す（表を作り直す書き換えはしない）。
2. エラーを出しうる CASE の分岐は、命令にマスクを渡して、マスクの立った行だけを計算・エラー判定する（try で囲む流用はしない）。
3. mark join（半結合の結果を真偽値の列として返す）を入れる。式の中の EXISTS / IN、OR を含む相関 EXISTS、NOT IN の三値をこれで表す。1 の結合表の拡張と一緒に入れる。
4. 浮動小数の集約は、計画や並列度で下位の桁が変わってよい。比較は相対誤差で行う。var / stddev はこの前提で足す。
5. 最終的には IR が今の実行器をすべて置き換える。そのため「IR だけ」で動かす設定を用意する。
6. 計画の形やカウンタを確かめる回帰テストは、IR 側でも同じ意味のカウンタを出し、落ちるテストを IR の未対応機能の一覧（カバレッジ）として追跡する。

5 の実装（済み）：

- `TINYLAMB_IR_FALLBACK=error`（または `ConfigureTinylambIr`）で、IR が受けられない SELECT は今の実行器に回さず、理由を書いた `kNotImplemented` で失敗する。既定は `engine`（今の実行器に回す）。
- IR が組み立てを諦めた理由ごとの回数を `GetTinylambIrFallbackReasons()` で取れる。
- `ExecuteSelect` で諦めた文を、今の実行器の中の relational フックがもう一度組み立てていた（理由が 2 回数えられ、組み立て時間も 2 回かかっていた）のを直した。
- 訂正：§8.18 で「エンジンの集約の速い経路が IR のフックを通らない」と書いたのは誤り。`ROUND(SUM(x))` が IR に来なかったのは、組み立て器の集約の収集が関数呼び出しの引数を見ていなかったため。直した。

6 の実装（済み、第 1 段）：

- EXPLAIN は、IR の計画を今の実行器の演算子名（HashJoin / LeftHashJoin / SemiHashJoin / AntiHashJoin / HashAggregate / Distinct / TopN / Sort / Window）で並べ、その後に RelProgram を出す。
- EXPLAIN ANALYZE は `TinylambIR(materialized=…, hash_joins=…, …)` の形で、今の実行器と同じ名前のカウンタを出す。意味の対応は `query/tinylamb_ir_profile.hpp` の表のとおり（JoinTable の探索の種類、結合と集約が同じパイプラインにあるか、集約の結果から結合表を作っているか、agg.dense か、など）。IR にない機能（索引走査、計画キャッシュの再利用、辞書頻度での集約など）は 0 を出す。
- 状態に入った行数（`aggregate_input_rows` など）は、EXPLAIN ANALYZE の間だけ、状態への操作をすべて proxy にして数える。
- `~/ir-data/ir_ledger.sh TAG` で、`TINYLAMB_IR=jit` の relational_regression_test と query_test を流し、落ちたテストを最初に落ちたカウンタ名ごとにまとめる。最初の結果（l1）は 47 件（前は 63 件）。残りの多い順：計画キャッシュ（PlanCacheStats / template）11、辞書集約 5、Values（定数表）2、pushed_group_joins 2、aggregate_input_rows 2、ほか 1 件ずつ。
