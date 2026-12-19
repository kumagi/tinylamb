# 30. 実データで選ばれる圧縮方式と部品の計測

> **位置づけ（2026-12-20 注記）**: 本書は旧 68 方式時点の計測記録である。現行の PAX は 11 方式（[`pax_chunk.hpp`](../../table/pax_chunk/pax_chunk.hpp) の `0..10`）に整理されており、現行の圧縮列設計は [74 §4.14、6.6](74-lambir.md) を参照。過去 68/67 方式の名残はコード中から痕跡をなくし、P6 の移行完了後に本書を含む旧 68 方式前提の記述もドキュメントから削除・整理する。

2026-12-06 の計測。目的は、実データで実際に選ばれる方式と部品を数え、TinylambIR の圧縮実行をどの部品から作るかの優先順位を決めること。部品の記号は [20](20-codec-primitives.md) を参照。

## 0. 結論

- **68 方式のうち、4 データセットのどれかで使われたのは 27 方式。41 方式は一度も選ばれなかった。**
- データセットごとの使用数: TPC-DS 20、ClickBench 19、Public BI（MLB_11）9、TPC-H 8。
- 一度も選ばれなかった 41 方式: Rle, Dict, DeltaFp, Bitmap, XorFor, Wavelet, DeltaFor, DeltaBitweave, ByteSlice, Gorilla, Fsst, DdRice, Chimp, DeltaVarint, RleDict, AnsFor, OpRle, XorForC, GorillaC, ChimpC, Interp, DeltaPfor, WaveletR, Qpp, Bp128, Rle8, Chimp128, AlpRdTans, Patas, RleIdx, StreamVByte, HuffDict, D2Pfor, SimdFor, DeltaSimd, S4, Sfor, ExpFor, SortDict, Postings, FastPfor。
  - Rle と Dict は単独では選ばれないが、Freq・DictX・RleX・ALP の**内側の葉としてはよく使われる**。
  - XOR 系の浮動小数（Gorilla/Chimp/Patas とその派生）は全滅で、浮動小数は ALP が全部取る。
  - SIMD 向けのビット詰め（Bp128/SimdFor/FastPfor）は全滅で、BitWeave が勝つ。FSST も全滅で、DStream が勝つ。
- **最も効く部品はデータセットで変わる**（TLCS 全体の符号化後バイト数を、最も外側の部品に割り当てた比率）。

| データセット | 1 位 | 2 位 | 3 位 |
|---|---|---|---|
| TPC-DS SF1 | T.dec（ALP）49% | S.dict 17% | T.for 14% |
| TPC-H SF1 | S.str 60% | T.for 17% | S.dict 15% |
| ClickBench 500 万行 | S.dict 49% | S.str 37% | L.fixed（Plain）5% |
| Public BI MLB_11 | S.dict 41% | S.str 19% | T.dec 19% |

- この結果から、最初の部品を 8 個（Const、Raw/BitPack、For、Dict、Rle、Patch、Alp、Str）＋展開しかできない葉に決めた（[40](40-high-spec-v0.1.md)）。

## 1. 方法

- 計数用のコードはブランチ `exp/pax-scheme-census`（`8cc468ac` から分岐、master には入れていない）にある。
  - 環境変数 `TINYLAMB_PAX_CENSUS=<path>` を設定すると、次の 2 種類の行をファイルに書き出す。
    - `R <型 I|D|S> <方式> <行数> <元のバイト数> <符号化後のバイト数> <再選択か> <内側の方式 1> <内側の方式 2>`: PAX の各領域（1,024 行の行グループ × 列）ごと。「再選択か」が 0 の行は、列ごとのヒント（直前の方式）の使い回し。
    - `C <列番号> <型> <TLCS 符号化> <行数> <元のバイト数> <符号化後のバイト数>`: TLCS の各列ブロックごと。
  - `tinylamb_tpcds_compare` の `--compact-all` は、表ごとに `T <表名>` の行を挟む。
  - 集計は `git show 9304dc56:scripts/pax_census_report.py`、Public BI の変換は `git show 9304dc56:scripts/mlb11_to_dataset.py`（どちらも同じブランチ）。
- 手順:

```sh
cmake -S . -B build-census -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_C_COMPILER=clang
cmake --build build-census --target tinylamb_tpcds_compare
build-census/tinylamb_tpcds_compare db-x --load DATASET
TINYLAMB_PAX_CENSUS=$PWD/x.census build-census/tinylamb_tpcds_compare db-x --compact-all
python3 scripts/pax_census_report.py x.census
```

- データ:
  - TPC-DS SF1、TPC-H SF1（[`benchmark/comparison/README-tpcds.md`](../../benchmark/comparison/README-tpcds.md)、[`README-tpch.md`](../../benchmark/comparison/README-tpch.md) の手順で作ったデータセット）
  - ClickBench 500 万行（`hits_0`〜 の先頭 500 万行、105 列。[`README-clickbench.md`](../../benchmark/comparison/README-clickbench.md)）
  - Public BI MLB_11 全 186,593 行・全 40 列（CWI 配布の `MLB_11.csv.bz2`）。型は公開スキーマに従い、smallint は INT64、decimal は DOUBLE、varchar は STRING。既存の cloud-bi ベンチは 7 列しか読み込まないので、それとは別のフィクスチャ。
  - DECIMAL は、既存の比較条件どおり DOUBLE として格納している。
- 速度は測っていない（圧縮の結果を数えただけ）。

## 2. 結果

### 2.1 TLCS の列ブロック単位（どの符号化に回ったか、セル数の比）

| | TPC-DS | TPC-H | ClickBench | MLB_11 |
|---|---:|---:|---:|---:|
| セル数（行 × 列） | 2.21 億 | 1.17 億 | 5.25 億 | 746 万 |
| TLCS 合計（符号化後 / 元） | 312 / 1,786 MB | 349 / 1,296 MB | 1,463 / 5,764 MB | 9.8 / 64.6 MB |
| PaxNative | 73.5% | 53.8% | 36.1% | 40.0% |
| 表で共有する辞書（kNarrowDict） | 26.5% | 46.2% | 63.9% | 60.0% |

旧来の TLCS 符号化（XorDouble、FrontDict、PhraseTable、Zstd など）は、4 データセットとも事実上使われていない。ClickBench と MLB では**セルの 6 割が共有辞書**に回る。

### 2.2 PAX の方式

| | TPC-DS | TPC-H | ClickBench | MLB_11 |
|---|---:|---:|---:|---:|
| 使われた方式 | 20 | 8 | 19 | 9 |
| 行数の 50/90/99% をカバーする方式数 | 2/6/12 | 1/4/6 | 4/11/16 | 1/3/5 |
| バイト数の 50/90/99% をカバーする方式数 | 1/4/9 | 1/3/4 | 2/6/13 | 2/3/5 |

データセット別の使用状況（x = 使われた）:

| 方式 | DS | H | CB | MLB | | 方式 | DS | H | CB | MLB |
|---|---|---|---|---|---|---|---|---|---|---|
| Alp | x | x | . | x | | OpDict | x | . | x | . |
| BitWeave | x | x | x | x | | PBitS | x | . | . | . |
| DStream | x | x | x | x | | Pfor | . | . | x | . |
| Const | x | . | x | x | | Pla | x | . | x | x |
| Freq | x | . | x | x | | Plain | . | . | x | . |
| Arith | x | x | . | . | | RleBp | x | . | x | . |
| DeltaFastPfor | x | . | x | . | | RleDelta | x | . | x | . |
| DictX | x | . | x | . | | RleX | x | . | . | . |
| EliasFano | x | x | . | . | | Simple8b | . | . | x | x |
| ForBp | x | . | x | . | | Sparse | . | . | . | x |
| FrontCode | . | . | x | . | | Template | x | x | x | . |
| Lane | x | x | . | . | | TileDict | . | . | x | . |
| Mod | x | x | . | . | | Topk | . | . | x | x |
| | | | | | | Wah | x | . | x | . |

#### TPC-DS SF1

| 方式 | 行 | 符号化後バイト | 圧縮率 | 部品 |
|---|---:|---:|---:|---|
| Alp | 39.1% | 62.4% | 3.3 | S.patch ∘ T.dec ∘ T.for ∘ L.fixed（内側は 62,157 領域すべて BitWeave） |
| RleBp | 16.7% | 3.7% | 24.1 | S.rle ＋ T.for ＋ L.fixed |
| BitWeave | 16.4% | 16.0% | 5.5 | T.for ∘ L.fixed |
| Freq | 11.2% | 9.6% | 6.1 | S.patch（内側は Rle 9,231 / ForBp 6,853 / BitWeave 1,606 …） |
| RleDelta | 4.1% | 0.2% | 89.6 | S.rle ＋ T.d1 |
| DeltaFastPfor | 3.6% | 1.9% | 10.1 | T.d1 ∘ T.for ∘ S.patch ∘ L.fixed |
| Arith / Lane / Mod / Pla | 計 5.4% | 0.7% | 18〜51 | T.model ∘ S.patch（Arith の内側は 4,409 / 4,552 が Const） |

DOUBLE は Alp 89% / Freq 11% の 2 方式だけ。INT64・DATE は 15 方式で、上位は RleBp 30%・BitWeave 30%・Freq 11%。

#### TPC-H SF1

INT64・DATE は BitWeave 79%・EliasFano 14%・Lane 6%。DOUBLE は Alp 100%。VARCHAR は DStream 83%・Template 17%。**DStream（コメント列などの記号置換）が TLCS 全体のバイト数の約 60% を占め、圧縮率は 1.9**。

#### ClickBench 500 万行（DOUBLE 列なし）

| 方式 | 行 | 符号化後バイト | 圧縮率 |
|---|---:|---:|---:|
| Freq | 18.0% | 3.9% | 5.5 |
| Const | 17.1% | 0.0% | 1,024 |
| RleBp | 11.6% | 0.5% | 26.7 |
| DictX | 11.3% | **37.8%** | 2.1 |
| Template | 7.7% | 3.0% | 10.0 |
| BitWeave | 5.5% | 2.3% | 2.9 |
| Topk | 5.5% | 0.7% | 9.5 |
| Plain | 4.5% | 5.4% | 1.0（ハッシュ値など圧縮できない整数） |
| OpDict | 4.3% | 3.0% | 2.7 |
| FrontCode | 2.4% | **23.4%** | 1.5 |
| DStream | 2.2% | **16.9%** | 1.6 |

- PAX に回った VARCHAR は 6 方式（DictX 35%・Template 24%・Const 13%・OpDict 13%・FrontCode 7%・DStream 7%）で、PAX のバイト数の 73% を占める。DictX・FrontCode・DStream の 3 つで PAX バイトの約 78%。URL やタイトルのような長い文字列の圧縮率が 1.5〜2.1 と低く、全体の容量を決めている。
- 内側: Freq → Dict 15,362 / BitWeave 9,291 / Rle 4,841 / ForBp 3,506。DictX → BitWeave 9,060 / Rle 6,126 / Const 4,270 / ForBp 1,533。

#### Public BI MLB_11（全 40 列）

- PAX は Alp 54%（行）・Freq 28%・BitWeave 9%・DStream 6%・Simple8b 2%。DOUBLE は Alp 67% / Freq 33%。
- **ALP の内側が TPC 系と違って多様**: BitWeave 1,282、Const 135、Dict 92、Rle 81 領域。小数 3 桁の指標値は値の種類が少ないので、辞書や RLE が効く。Freq → Dict も 742 領域ある。
- VARCHAR（選手名など）は DStream のみで、圧縮率 1.6。チーム名・リーグ・守備位置は共有辞書に回る。

### 2.3 部品

一度も出てこなかった部品: **T.xor、T.d2、T.fbits、S.perm**。L.var は Simple8b（ClickBench・MLB で計 2〜3%）だけ。L.ent は EliasFano（TPC 系）だけ。

### 2.4 重ねがけの実際の深さ

使われている合成は浅く、決まった形に集中している。

- Alp → BitWeave（TPC 系は例外なくこの形）。MLB では → Const / Dict / Rle もある。
- Freq → Dict / BitWeave / Rle / ForBp / Const / Plain。
- DictX → BitWeave / Rle / Const / ForBp。
- Arith → Const（ほぼ純粋な等差数列）、まれに BitWeave / ForBp。
- RleX → (BitWeave|ForBp|Dict) / (BitWeave|ForBp)（TPC-DS のみ）。

### 2.5 v0.1 の 8 部品で扱える範囲

27 方式を [40 §3.1](40-high-spec-v0.1.md) のとおりに持ち上げた場合の被覆:

| | 部品として扱えるセル | 部品として扱えるバイト | うち S.str | 展開しかできない葉に落ちる主な方式 |
|---|---:|---:|---:|---|
| TPC-DS SF1 | 89.3% | 93.1% | 0.4% | RleDelta 3.0%, DeltaFastPfor 2.6%, Arith 2.1%, Lane 1.6% |
| TPC-H SF1 | 92.2% | 99.1% | 9.3% | EliasFano 5.1%, Lane 2.3% |
| ClickBench 5M | 95.2% | 97.6% | 4.5% | Topk 2.0%, Simple8b 1.0% |
| Public BI MLB_11 | 99.0% | 97.8% | 2.5% | Simple8b 0.9% |

## 3. 注意点

- **ヒントによる使い回し**: PAX の符号化器は、列ごとに直前に選んだ方式を一定数のブロックのあいだ再選択せずに使い回す。再選択が走ったのは全領域の約 3% だけ。今回の分布は「選択器が選んだ方式 × その使い回し」であり、全ブロックで選び直した場合の分布ではない。41 方式が選ばれなかった理由が、データの性質なのか使い回しなのかは、まだ分けられていない。
- **規模**: TPC 系は SF1、ClickBench は 500 万行（公式の 1 億行の 1/20）、Public BI は MLB_11 の 1 表のみ。
- DECIMAL を DOUBLE で持つ条件なので、ALP の比率はこの条件に依存する。DECIMAL を整数で持てば、T.dec の大部分は T.for に移るはず。
- 数えたのは圧縮の結果だけで、クエリが実際に読む列で重み付けしていない。

## 4. TinylambIR への含意

1. **最初の部品は 8 個で足りる**: S.dict（共有辞書を含む）、T.for、L.fixed、S.patch、S.rle、S.const、T.dec、S.str。T.model と T.d1 はその次。
2. **どのデータセットでも大きいのは辞書**。共有辞書はブロックをまたいで同じコードを使うので、通過表を表ごとに 1 回作ればよく、ブロック局所の辞書より有利。辞書の規則（通過表・コードの範囲・コードによる GROUP BY）を最初に作る。
3. **TPC-DS で次に効くのは ALP**。述語を仮数の整数範囲へ、SUM を整数の領域へ。MLB のように内側が Dict/Rle/Const になる場合も、規則の合成がそのまま効く。
4. **容量は文字列で決まる**。速度とは別に、容量の改善策として扱う。
5. 融合の検証は次の形から始める: `Patch→Alp→For→BitPack`、`Patch(top)→Dict`、`Dict→For→BitPack`、`Rle→For→BitPack`。

## 5. 次の候補

- ヒントを止めて全ブロックで選び直し、分布と圧縮率がどう変わるかを見る。
- TPC-DS と ClickBench のクエリが実際に読む列で重み付けし、「読まれるバイト」の部品の分布を出す。
- ClickBench を 1 億行に、Public BI を他のワークブックに広げる。
