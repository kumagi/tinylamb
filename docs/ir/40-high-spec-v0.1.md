# 40. TinylambIR-High 仕様 v0.1: 圧縮列の層

> **位置づけ（2026-12-20 改訂）**: 本書は旧 68 方式時点の調査・設計記録であり、現行の圧縮列設計は [74 §4.14、6.6](74-lambir.md) に統合した。現行の PAX（[`pax_chunk.hpp`](../../table/pax_chunk/pax_chunk.hpp) の 11 方式 `0..10`）と TLCS（[`tlcs_file.hpp`](../../table/tlcs_file.hpp) の 14 タグ）は浅い合成に整理されたため、ヒープ確保を伴うポインタ木 `Node<L>` は組まず、固定サイズの値型ディスクリプタとして `Representation` に直結させる。1,024 行の SubRegion ごとの方式変化による複数列 JIT の組み合わせ爆発を避けるため、1 列 × SubRegion 単位の圧縮述語・単一列集約境界と、少数の正規表現（`Flat` / `DictCodes` / `ForBitPack` / `Rle` / 行 ID）を読む後段の融合 JIT ステージを分ける（Data Blocks 型 2 段境界）。また SQL の `NULL`（validity）とは別に、MVCC スナップショット可視性 `visibility: AllVisible | Bitmask` を第一級で扱う。過去 68/67 方式の名残はコード中から痕跡を除去し、P6 の完了後に本書の旧 68 方式の記述もドキュメントから削除・整理する。

状態: **案（未実装）**。2026-12-06 版。決定事項は [00-index.md](00-index.md) の表と本書 9 章にまとめる。
関連: [10-background-survey.md](10-background-survey.md)（層構成の根拠）、[20-codec-primitives.md](20-codec-primitives.md)（部品分解）、[30-scheme-census.md](30-scheme-census.md)（実データでの採用状況）。

## 0. 位置づけと範囲

```
Cascades 物理プラン
  ↓
TinylambIR-High   ← 本書は、このうち「圧縮列の層」だけを定める
  ├ 圧縮列の層（v0.1）: 1 ブロック × 1 列の圧縮データに対する型・部品・演算・書き換え規則
  └ パイプラインの層（作りながら決める）: 状態（ハッシュ表など）、融合範囲、ステージング点
  ↓
TinylambIR-Low（平らな SSA。ベクタ型・マスク・Status 出口）
  ↓
LLVM-IR ほか
```

- **v0.1 の目標**: TLCS の圧縮データを、展開せずに型付きの木（符号化木）として表す。述語と集約を、木の外側から内側へ書き換えて押し込む。書き換えられない地点では展開する。
- **範囲外（v0.1）**: JOIN・ハッシュ集約の状態、パイプラインの融合、TinylambIR-Low の命令セット、ディスク書式の変更。v0.1 は**読み取り専用で、既存の TLCS をそのまま読む**。
- **部品**: 8 個 ＋ 展開しかできない葉 1 個。4 データセットでの被覆は下表（[30](30-scheme-census.md) の計数から算出）。

| | 部品として扱えるセル | 部品として扱えるバイト | うち S.str（当初は展開のみ） | 展開しかできない葉に落ちる主な方式 |
|---|---:|---:|---:|---|
| TPC-DS SF1 | 89.3% | 93.1% | 0.4% | RleDelta 3.0%, DeltaFastPfor 2.6%, Arith 2.1%, Lane 1.6% |
| TPC-H SF1 | 92.2% | 99.1% | 9.3% | EliasFano 5.1%, Lane 2.3% |
| ClickBench 5M | 95.2% | 97.6% | 4.5% | Topk 2.0%, Simple8b 1.0% |
| Public BI MLB_11 | 99.0% | 97.8% | 2.5% | Simple8b 0.9% |

## 1. 実行の単位

- **ブロック**: TLCS のブロック（最大 `RowPage::kMaxColumnarRows = 32768` 行）。IR の演算はすべてブロック単位で呼ばれる。行の位置はブロック内の 0 起点の番号 `i ∈ [0, N)`。
- **領域**: ブロック内の PAX の行グループ（`PaxChunk::kRowGroupSize = 1024` 行）。1 列 1 ブロックは、領域ごとに別の符号化木を持ちうる。したがって列ブロックの表現は**領域の列**（`Region[]`）で、各領域が `(行の範囲, 符号化木)` を持つ。共有辞書（kNarrowDict）の列ブロックは 1 領域として扱う。
- **選択**: 1.1 を参照。

### 1.1 選択の表現（ビットマスクと行番号リストの併用）

`Selection = Bitmask | RowList`。どちらを使うかは演算の側で選び、相互に変換できる。

- **Bitmask**: ブロックの行に対する 64 ビット語の配列（`ceil(N/64)` 語、端数ビットは 0）。既存の `PaxSelectionVector` と互換。**正規形**であり、`Filter` の出力と、複数の述語の AND / OR / NOT の組み立てはこちらで行う。選択率が中〜高いときの SIMD 評価に向く。
- **RowList**: 昇順の行番号（u16。ブロックは最大 32768 行なので足りる）。**選ばれた行が少ないとき**に速い。
  - `Gather`（遅延実体化）・点読み・ハッシュ表の probe のように「選ばれた行ごとに 1 回の仕事」をする演算では、ビットマスクだと全語を走査して立っているビットを探す必要がある。行番号のリストなら選ばれた行だけを直接回れる。
  - 選択率が数 % 以下になると、ビットマスクの走査コスト（N/64 語）が、仕事そのものより大きくなりうる。
  - 逆に、選択率が高いときや、別の列の述語とさらに AND を取るときは、ビットマスクのほうが速い。
- **切り替え**: `Filter` は常に Bitmask を返し、popcount を一緒に返す。`Gather` などの行単位の演算は、popcount が閾値（初期値 N/32。計測で調整する）未満なら RowList に変換して使う。変換結果はキャッシュする。

## 2. 型

### 2.1 論理型

`Int64 | Date | Double | VarChar`。v0.1 は `ValueType` の `kInt64 / kDate / kDouble / kVarChar` に対応する。`Bytes` と `Array` は範囲外。Date は Int64 と同じ物理表現（日数）で、論理型だけが違う。

### 2.2 圧縮列 `EncCol`

```
EncCol<L> = {
  logical : L                       // 論理型
  rows    : u32                     // ブロックの行数 N
  validity: Validity                // NULL の情報（2.3）
  regions : [ Region<L> ]           // 行の範囲が重ならず [0,N) を覆う
  props   : Props                   // 列ブロック全体の性質（2.5）
}
Region<L> = { begin: u32, end: u32, tree: Node<L> }
```

### 2.3 NULL（validity）

- NULL は**符号化木の外側**で持つ。`Validity = AllValid | Bitmap(bytes) | Compact(bytes)`。TLCS の nullmap（`nulls_offset / nulls_size`、compact 形式を含む）をそのまま指す。
- **NULL の行の物理値は未規定**として扱う。現行の PAX は NULL の位置に 0 を入れているが、書き換え規則はこの値に依存してはならない。
- 演算の結果に NULL を反映するのは、各演算の最後の段（4 章）。部品の書き換え規則は NULL を知らない。

### 2.4 符号化木 `Node`

```
Node<L> = { prim: PrimId, attrs: Attrs, children: [ Node<L'> ], payload: Span }
```

- `payload` は TLCS ファイル（mmap またはバッファ）上の、その節点が直接持つバイト列への参照。**木を作る（持ち上げる）ときにデータは展開しない**。
- 子の論理型 `L'` は親と違ってよい。例: `Alp` の子は Int64（仮数）、`Dict` の子は値列（論理型 L）とコード列（Int64）。
- **形のハッシュ**: `prim` と、形に効く属性（ビット幅・辞書の有効範囲・内側の構造など）だけから計算するハッシュ。値（base、指数、辞書の中身）は含めない。JIT のコンパイル結果はこのハッシュで共有する。

### 2.5 性質 `Props`

各節点と列ブロックが持つ。部品は子の性質から自分の性質を導く。

| 性質 | 意味 | 主な使い道 |
|---|---|---|
| `range: [lo, hi]` | 非 NULL 値の範囲（Double は数値の範囲） | ゾーンマップ判定、述語の全真・全偽判定 |
| `ordered(collation)` | 物理値の順序が、指定した照合順序での論理値の順序と一致する | 範囲述語を物理側の範囲に移せる（For、順序保存 Dict、ソート済み FrontCode） |
| `monotone` | 行の順に非減少 | 範囲述語を行の区間に変換（v0.1 は宣言のみ） |
| `distinct_le: k` | 異なる値は k 個以下 | 通過表・ヒストグラムの大きさ |
| `const` | 全行が同じ値 | ブロック単位の判定 |
| `random_access` | 1 行だけを O(1) 程度で取り出せる | 遅延実体化（Gather） |

### 2.6 辞書の有効範囲（scope）

`Dict` は属性に `scope ∈ { Region, Block, Table }` と `dict_id` を持つ。

- `Table`: kNarrowDict。列ごと・ファイルごとの辞書（最大 254 個）を全ブロックで共有する。ブロックごとに `dict_mask`（256 ビット）、`min_code / max_code`、`const_code` を持つ（[`table/tlcs_file.hpp`](../../table/tlcs_file.hpp) の `ColumnMeta`）。
- `Region`: PAX の DictX / OpDict / Freq の内側の Dict など。
- **規則**: `scope = Table` の辞書に対する述語の通過表は、**クエリ × 列ごとに 1 回だけ**作り、全ブロックで使い回す。ブロックでは `dict_mask` と通過表の AND を取れば、ブロック全体が全偽・全真かを判定できる。

### 2.7 VarChar の照合順序

[`type/collation.hpp`](../../type/collation.hpp) に合わせる。

- `kNone`（既定）と `kBinary`: **バイト列の辞書順**（memcmp）。UTF-8 では Unicode のコードポイント順と一致する。
- `kCaseInsensitive`: 大文字小文字を区別しない比較（`CompareWithCollation` の定義に従う）。
- ENUM の順位を持つ値は、その順位で比較する（現行の `TryLess` / `CompareWithCollation` に従う）。

書き換え規則は、照合順序を述語の一部として受け取る。`ordered(collation)` が述語の照合順序と一致しない場合は、範囲述語を物理側に移してはならない（通過表か展開で評価する）。

## 3. 部品（v0.1 の 9 個）

表記: `decode(node) : [L; n]` は、その節点が表す n 行の値。数式はすべて、現行の復号とビット単位で一致する定義とする。

| # | 部品 | 属性 / 子 | decode の定義 |
|---|---|---|---|
| P1 | `Const` | 値 v | `[v; n]` |
| P2 | `Raw` | 幅 w（8/16/32/64）、バイト順 | 固定幅の生値。Double は IEEE のビット列 |
| P3 | `BitPack` | ビット幅 w、並び（bit / byte） | 符号なし整数 `u_i`（0 ≤ u_i < 2^w） |
| P4 | `For` | base b / 子: 符号なし整数 | `b + u_i`（2 の補数で wrap） |
| P5 | `Dict` | scope, dict_id, ordered / 子: 値列 D、コード列 c | `D[c_i]`（c_i ≥ \|D\| は破損） |
| P6 | `Rle` | / 子: run 値 V、run 長 R | V[k] を R[k] 回ずつ並べたもの（ΣR = n） |
| P7 | `Patch` | 種類（top / positions）/ 子: base、例外の位置、例外の値 | base を基に、例外の位置だけを例外の値で置き換えたもの |
| P8 | `Alp` | 指数 e（0〜18）/ 子: 仮数 m（Int64） | `double(m_i) / F[e]`（F[e] = 10^e の binary64 定数）。例外は外側の `Patch` で表す |
| P9 | `Str` | 種類（Template / FrontCode / DStream） | 既存のデコーダによる文字列列。規則は 5.2 の順で段階的に足す |
| — | `Opaque` | 方式番号 / payload | 既存の `DecodeInt64ColumnRg` などで展開した値。**展開のみ** |

補足:
- `Patch(top)` は Freq: 最頻値 1 個と行ごとのビットマップ（1 = 最頻値）、例外の値は子。`Patch(positions)` は ALP の例外と Sparse: 位置の昇順リストと値。
- `Raw` と `BitPack` は葉。`Const` も葉。
- `Opaque` は「互換性の床」でもある。未知の方式・将来の方式・WASM で同梱するデコーダは、すべてここに入る（[20 §4](20-codec-primitives.md) の L0）。

### 3.1 既存の方式から木への持ち上げ（使われている 27 方式 ＋ 共有辞書）

| 現行 | 持ち上げ後の木 |
|---|---|
| TLCS kNarrowDict | `Dict(scope=Table) [ D, BitPack(c) ]` |
| Plain | `Raw(64)` |
| Const | `Const` |
| BitWeave | `For(b) [ BitPack(w, bit) ]` |
| ForBp | `For(b) [ BitPack(8·bpv, byte) ]` |
| Alp | `Patch(positions) [ Alp(e) [ 内側 ], 位置, 値 ]`。内側は Const / Rle / Dict / BitWeave。復号は `pax_chunk_access.cpp` の `Scheme::kAlp`（ヘッダ `[exp u8][backend u8][nexc u16][例外 (pos u16 + val 8B) × nexc][内側]`） |
| Freq | `Patch(top) [ Const(top), bitmap, 内側 ]`。内側は Rle / ForBp / BitWeave / Dict / Const / Plain |
| Sparse | `Patch(positions) [ Const(0), 位置, 内側 ]` |
| RleBp | `Rle [ For(min) [ BitPack(value_width) ], BitPack(length_width) ]`（`EncRleBpI64` は run 値を最小値からのオフセットにしてビット詰めし、run 長も別にビット詰めする。ヘッダは base i64・2 つの幅・run 数） |
| RleX | `Rle [ 内側, 内側 ]` |
| DictX | `Dict(scope=Region) [ D（生 / FSST）, 内側 ]` |
| OpDict | `Dict(scope=Region, ordered(binary)) [ D, BitPack ]` |
| Template / FrontCode / DStream | `Str(種類)` |
| RleDelta, DeltaFastPfor, Arith, Lane, Mod, Pla, EliasFano, Simple8b, PBitS, Pfor, Wah, Topk, TileDict | `Opaque`（後から部品化） |
| それ以外の 41 方式 | `Opaque` |

持ち上げは、ヘッダを読んで子の範囲を決めるだけで、値は展開しない。ヘッダの検証（長さ・個数・範囲）は、既存のデコーダと同じ条件で行う。不正なら `kCorrupt`。

## 4. 演算（圧縮列の層）

すべて `StatusOr<...>` を返す。例外は使わない。

| 演算 | 入力 | 出力 | 備考 |
|---|---|---|---|
| `Decode` | EncCol, 選択（任意） | SoA の値ベクタ ＋ validity | 選択がある場合は選ばれた行だけを詰めて返す |
| `Filter` | EncCol, 述語 p, 入力の選択 | Bitmask ＋ popcount（p が TRUE の行のみ） | NULL の行は常に偽（SQL の 3 値論理の WHERE に合わせる）。`IS NULL` / `IS NOT NULL` は validity だけで決まる |
| `Aggregate` | EncCol, 集約 a, 選択 | 部分集約の状態 | COUNT(*) / COUNT(col) / SUM / MIN / MAX。NULL は除外 |
| `GroupKeys` | EncCol, 選択 | グループのキー列 | 辞書の列はコードのまま返し、キーの比較をコードで行えるようにする（辞書の参照を一緒に返す） |
| `Gather` | EncCol, 選択（RowList 推奨） | 値ベクタ | 遅延実体化用。`random_access` がない木では、領域を展開してから拾う |

### 4.1 述語の言語（v0.1）

- `Cmp(op, c, collation)`（op ∈ `=`, `≠`, `<`, `≤`, `>`, `≥`）
- `Range(lo, lo_incl, hi, hi_incl, collation)`
- `In(set, collation)`
- `IsNull`、`IsNotNull`
- AND / OR / NOT は列の層の外で、選択のビット演算として組み立てる。NOT は「値が非 NULL かつ p が偽」と定義する（3 値論理）。
- **VarChar は `=`, `≠`, `<`, `≤`, `>`, `≥`, `In` を v0.1 の範囲とする**（照合順序は 2.7）。`≠` は「非 NULL かつ `=` が偽」。LIKE と正規表現は範囲外（Str の規則の段階 3 以降で扱う）。

## 5. 書き換え規則の契約

各部品は、次の 2 つの関数を持つ。

```
PushPred(node, p) -> { AllTrue | AllFalse
                     | Child(child_index, p')          // 子への述語に書き換え
                     | PerEntry(table)                 // 辞書の通過表など
                     | Materialize }                   // ここで展開して評価
PushAgg(node, a)  -> { Closed(value)                   // 閉じた式で完結
                     | Child(child_index, a', weight)  // 子の集約と重み
                     | Materialize }
```

- 規則は外側から順に当てる。最初に `Materialize` が返った節点で、その部分木だけを展開し、そこから上の規則は展開済みの値に対して評価する。
- `Opaque` は常に `Materialize`。`Str` は 5.2 の段階に応じて規則を持つ。
- 結果はすべて**展開して評価した結果と一致しなければならない**（6 章の差分試験で担保）。

### 5.1 v0.1 で実装する規則

| 部品 | 述語 | 集約 |
|---|---|---|
| Const | v を 1 回評価 → AllTrue / AllFalse | COUNT = n、SUM = v·n（6.2 / 6.3）、MIN = MAX = v |
| Raw / BitPack | Materialize（ただし融合したループで評価する。Low の責務） | Materialize（同上） |
| For | 定数を b だけずらして子へ（`ordered`）。ずらした範囲が `[0, 2^w)` の外なら AllTrue / AllFalse | SUM = b·n + SUM(子)、MIN/MAX = b + 子 |
| Dict | 辞書の各エントリを 1 回評価して通過表 → `PerEntry`（どの照合順序でも使える）。`ordered(collation)` が述語と一致すれば、範囲述語はコードの範囲 `[lo, hi)` として子へ。`scope = Table` は通過表をクエリで 1 回だけ作り、`dict_mask` との AND でブロック単位の判定 | COUNT/SUM: コードのヒストグラム · 辞書（重み付き和）。MIN/MAX: 出現するコードの辞書値の最小・最大 |
| Rle | run の値ごとに評価し、run 単位で選択を作る | SUM = Σ V[k]·R[k]、COUNT = Σ R[k]（選択がある場合は run を選択で切る） |
| Patch | base と例外を別々に評価し、例外の位置で base の結果を上書き | 集約(base の非例外行) ＋ 集約(例外)。top の場合、base は定数なので COUNT·top |
| Alp | 6.1 の厳密な閾値で、仮数の範囲述語に書き換えて子へ | MIN/MAX: 子の MIN/MAX を decode。SUM: 6.2（指数ごとの仮数の Int128 和） |

### 5.2 Str の部品化（効きそうな順）

「Str の部品化」とは、v0.1 で展開しかできない文字列の符号化に、述語や集約を押し込む規則を足していくこと。次の順で試す。各段階は、計数（[30](30-scheme-census.md)）とクエリで効果を確かめてから次へ進む。

1. **Template**（ClickBench の PAX 行の 7.7%、TPC-H の 2.9%）: 構造のある文字列を「行で共通の骨格」と「固定幅の数字の並び」に分けて持っている。数字の部分は既存の整数の領域（For / BitPack など）なので、木を `Str(Template) [ 骨格, 数字列 1, 数字列 2, … ]` と持ち上げれば、数字の部分はそのまま 8 部品の規則に乗る。`=` と `In` は「骨格の一致 ＋ 各数字列の整数比較」に、前方一致や範囲も多くの場合は数字列の範囲に書き換えられる。GROUP BY も数字列のキーで行える。
2. **FrontCode**（ClickBench の PAX バイトの 23%）: 前方一致の圧縮で、ソート済み（単調フラグ）のことが多い。単調なら `=` と範囲述語は再開点の二分探索で、該当する行の区間として求められる（全行を展開しない）。単調でない場合は展開。
3. **DStream**（TPC-H の容量の 60%）: 記号置換。`=` は、比較する定数を同じ記号表で符号化して符号列どうしを比べられるかを検証してから使う（符号化が一意である必要がある。貪欲な最長一致なら一意なはずだが、実装で確認する）。LIKE '%x%' は当面展開。

`≠` と大小比較の多くは、段階 1 と 2 でまかなえる見込み（ClickBench の `SearchPhrase <> ''` のような「空文字でない」判定は、Template / FrontCode / Dict のどれでも長さ 0 の判定に落とせる）。

## 6. 正しさの規約

### 6.1 ALP の述語の厳密さ

`f(m) = double(m) / F[e]` は、int64 → binary64 の変換（最近接偶数丸め）と、正の定数による除算（同じく丸め）の合成なので、**m について単調非減少**である。したがって `f(m) < c` のような述語は、`f` 自身を使った二分探索で求めた整数の閾値 t により、`m < t` と**厳密に同値**になる（境界の丸めを考える必要がない）。

- 閾値は `f` そのもので計算する（`pow` や別の丸めを使わない）。`F[e]` は既存の `AlpFactorOf(e)` と同じ定数を使う。
- NaN・−0・非有限値は、ALP では常に例外（`Patch`）側にあるので、仮数側の比較の対象にならない。例外側は値を直接評価する。
- `=` は `t_lo ≤ m < t_hi`（`f(m) = c` となる m の区間）。区間が空なら、仮数側は AllFalse。

### 6.2 DOUBLE の SUM（決定: 案 B）

**`SUM(DOUBLE)` の結果は、入力の非 NULL 値の正確な和（実数としての和）を、最後に 1 回だけ binary64 へ最近接偶数丸めした値とする。**

- 加算の順序・並列度・ブロックの分け方によらず、結果はビット単位で同じになる。
- 特殊値: 入力に NaN があれば NaN。+∞ と −∞ が両方あれば NaN。どちらか一方だけなら、その無限大。有限値の正確な和が binary64 の範囲を超える場合は、丸めの規則どおり ±∞。
- 実装:
  - 一般の DOUBLE（Raw、Dict の値、Patch の例外など）は、**正確な累積器**（固定小数点の長い整数で binary64 の全範囲を持つ superaccumulator）に足す。
  - ALP の仮数は、指数 e ごとに Int128 で足し、最後に `Σm / 10^e` を正確な累積器に正しく足し込む（Σm は整数なので、10^e で割った値を正確に表すには、累積器側で e ごとに分けて持つか、有理数として扱う。実装で選ぶ）。
  - Dict の SUM はヒストグラム（Int64 の個数）× 辞書値を、正確な累積器に足す。
  - 部分集約の状態は正確な累積器そのもので、並列のマージもこれを足し合わせるだけ。
- 影響: 現行と結果の末尾ビットが変わるクエリがある。既存の試験のうち DOUBLE の SUM を厳密に比較しているものは、期待値を新しい定義に合わせて直す。ベンチの照合（相対誤差 1e-9）は影響を受けない見込み。
- AVG(DOUBLE) は「正確な和 ÷ 個数」を 1 回丸めた値とする（SUM と同じ理由）。
- この定義を実装に入れるときは、[`docs/expression_evaluation.md`](../expression_evaluation.md)（AST / Bytecode / JIT の等価性の契約）も同じ変更で更新する。

### 6.3 整数の溢れ

SUM(Int64) の途中経過は Int128 で持ち、最終値が Int64 に収まらなければ、現行と同じ Status のエラーを返す。`For` の `b·n` も Int128 で計算する。

### 6.4 差分試験

すべての規則は、「持ち上げた木に規則を当てた結果」と「既存のデコーダで展開してから評価した結果」をビット単位で比べる試験を持つ。入力は既存の `tlcs_file_test` と PAX の fuzzer のコーパス、計数で使ったブロック。SUM(DOUBLE) は、展開した値を正確な累積器（試験用の参照実装、たとえば多倍長の有理数）で足した結果と比べる。

## 7. TinylambIR-Low への引き渡し（要件だけ）

- 各部品は `decode` を、TinylambIR-Low の命令（ループ、ビット抽出、gather、マスク）の断片として出せること。行ごとの関数呼び出しは不可。
- `Materialize` の地点の展開と、その上の評価は、1 本のループに融合できること。v0.1 の検証対象は次の 4 形: `Patch→Alp→For→BitPack`、`Patch(top)→Dict`、`Dict→For→BitPack`、`Rle→For→BitPack`（RleBp）。
- ベクタの幅は抽象的にする（AVX2 / AVX-512 / NEON は Low の下で選ぶ）。

## 8. 既存実装との関係と移行

- 持ち上げは `table/` の新しいモジュール（仮称 `table/enc_tree/`）に置き、TLCS の `ColumnMeta` と PAX のヘッダを読む。書き込み経路には触らない。
- 旧版の `pax_jit.cpp`（削除前のコミット `1b170998`） の方式ごと・クエリ形ごとの経路（`PaxDoubleRangePred`、`PaxJitQ1DoubleResult` など）は、v0.1 の規則で同じ結果が出ることを差分試験で確認した後、段階的に置き換える。
- **最初の縦切り**: TPC-H Q6 と Q1 の lineitem（日付は BitWeave または EliasFano、数値は ALP または共有辞書、フラグは共有辞書）。持ち上げ → `Filter` → `Aggregate`（COUNT / SUM / MIN / MAX）を通し、現行の結果と一致すること（SUM(DOUBLE) は 6.2 の新しい定義での一致）、速度が現行の `pax_jit` 経路以上であることを確認する。EliasFano は v0.1 では `Opaque` なので、そこで展開経路が正しく働くことの確認にもなる。

## 9. 決定事項と残り

| # | 項目 | 状態 |
|---|---|---|
| 1 | DOUBLE の SUM の意味 | **決定: 案 B**（6.2） |
| 2 | RleBp のレイアウト | **確定**: `Rle [ For(min) [ BitPack ], BitPack ]`（3.1） |
| 3 | VarChar の比較 | **決定**: `=`, `≠`, `<`, `≤`, `>`, `≥`, `In` を範囲に含める。照合順序は既存の `Collation` に従う（2.7、4.1） |
| 4 | 選択の表現 | **決定**: Bitmask を正規形とし、選ばれた行が少ない行単位の演算では RowList を併用（1.1）。切り替えの閾値は実測で決める |
| 5 | Str の部品化の順序 | **決定**: Template → FrontCode → DStream の順に試す（5.2） |
| 6 | パイプラインの層 | 作りながら決める |

残りの実測項目:
- RowList に切り替える閾値（初期値 N/32）。
- 正確な累積器の実装方式と、SUM(DOUBLE) の速度への影響（現行の単純な加算と比べてどれだけ遅くなるか。ALP と Dict の経路では、むしろ速くなる見込み）。
