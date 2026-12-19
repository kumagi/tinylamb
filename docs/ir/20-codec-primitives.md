# 20. 圧縮方式の部品分解と、部品ごとの圧縮実行の規則

> **位置づけ（2026-12-20 注記）**: 本書は旧 68 方式（`67-scheme`）時点の調査記録である。PAX はすでに 11 方式（[`pax_chunk.hpp`](../../table/pax_chunk/pax_chunk.hpp) の `0..10`、`kPaxSchemeCount == 11`）へ整理され、現行の圧縮列設計は [74 §4.14、6.6](74-lambir.md) に統合された。過去 68/67 方式があったことの名残（テスト名などのコード中の痕跡を含む）はコードから除去し、P6 の移行完了後に本書の旧 68 方式の記述もドキュメントから削除・整理する。

対象: [`table/pax_chunk/pax_chunk.hpp`](../../table/pax_chunk/pax_chunk.hpp) の `PaxChunk::Scheme`（2026-12-06、`8cc468ac` 時点）。目的は「68 通りの方式は少数の部品の組み合わせではないか」を確かめ、コーデックを部品の木（ホワイトボックス）として扱う設計の根拠にすること。

## 0. 結論

- 列挙は 0〜67 の **68 値**（コメントや TLCS 側では「67-scheme」と呼んでいる）。ほぼすべてが **約 21 個の部品**の合成として書ける。
- コード自身がそれを示している。`kD2Pfor`・`kDeltaSimd`・`kFastPfor`・`kDeltaFastPfor` のコメントには「derivative × inner-codec 表の空きマス」「(locality × patching) 表の空きマス」を埋めるために足した、とある。**68 方式は、部品の組み合わせを 1 マスずつ手で実体化した結果**であり、重ねがけ（カスケード圧縮）の妥協解と言える。
- 一般的な重ねがけは浅い。`kRleX` / `kDictX` は葉の許可リスト（PLAIN/CONST/RLE/FORBA/DICT/BITWEAVE）に限った深さ 1。ほかに `EncodeInnerI64` で内側の列を選び直すのは、例外列（Freq・ALP・Arith など）、RLE の値と長さ、辞書のコード列だけ。それ以外の組み合わせはすべて専用の方式番号として固められている。
- 圧縮実行のカーネルは**方式 × 演算子ごとの手書き**。`table/pax_chunk/*.cpp` は合計約 53.7k 行あり、`XxxRegionCountSum`・`XxxCompareMask`・`XxxSelectedSum` が方式ごとに並ぶ。旧版の `pax_jit.cpp`（削除前のコミット `1b170998`）（約 15.1k 行）の LLVM JIT も、圧縮したまま直接処理できるのは主に Plain/Const/Dict/OpDict/BitWeave/ALP 系に限られ、式の形（`PaxDoubleAggShape`）やクエリ専用の結果（`PaxJitQ1DoubleResult`）まで列挙している。
- [`docs/BtrBlock.md`](../BtrBlock.md) の `kBtrCascade` 案（節点 = scheme・type・children の木）は、そのまま部品の木の器として使える。節点の種類を「方式」ではなく「部品」にし、各部品に下記の規則を持たせればよい。

## 1. 部品の一覧

### 値の変換（可逆な写像。子は変換後の整数列）

| 記号 | 部品 | 内容 |
|---|---|---|
| T.for | Frame of Reference | v − base（ブロック単位、128 行単位、レーン単位などの局所性つき） |
| T.d1 | 1 階差分 | v[i] − v[i−1]（チェックポイント付き） |
| T.d2 | 2 階差分 | 差分の差分 |
| T.xor | 直前との XOR（浮動小数） | Gorilla / Chimp / Patas の系統 |
| T.dec | 10 進分解（浮動小数） | v = m / 10^e。ALP（ブロック共通の e）、Pseudodecimal（行ごとの e）、ALP-RD（左右分割） |
| T.fbits | 浮動小数のビット変換 | 全順序を保つビット変換（EXP-FOR）、非負単調のビット変換（SFOR） |
| T.model | 厳密モデルの残差 | 等差 a+i·d、区分線形、剰余アフィン、K 本のインタリーブ、2 次式（QPP、推測） |
| T.zz | zigzag | 符号付き → 符号なし（内部用） |

### 構造（行と値の対応を変える）

| 記号 | 部品 | 内容 |
|---|---|---|
| S.const | 単一値 | 1 値 × N |
| S.dict | 辞書 | 一意値の表 ＋ コード列。属性: 順序を保つか（OpDict）、有効範囲（64 行タイル / 領域 / 表全体） |
| S.rle | ランレングス | run 値列 ＋ run 長列。属性: 単調か、再開索引の有無 |
| S.patch | 例外 | 主の値 ＋ 例外の位置と値（Freq は最頻値 1 個、TopK は上位 K 個、PFOR は幅超過の外れ値、Sparse は NULL 以外の位置リスト） |
| S.perm | 置換 | グループ内でソートして置換を持つ（SortDict）、辞書の転置（Postings: 値ごとの行 ID 列） |
| S.bool | 2 値 | true/false の 2 値 ＋ ビットマップ |
| S.str | 文字列の分解 | 記号置換（FSST / DStream / PhraseTable）、前方一致の圧縮（FrontCode）、骨格 ＋ 数字列（Template）、Zstd |

### 葉の表現（ビットの並べ方）

| 記号 | 部品 | 内容 |
|---|---|---|
| L.fixed | 固定幅 | バイト単位（FOR-BA）、ビット単位の横詰め（BitWeave）、128 行単位の幅（BP128）、4 レーンのインタリーブ（SimdFor）、8 ビット run（Rle8） |
| L.slice | 縦（ビットスライス） | ByteSlice（PBitS も同系と推測） |
| L.var | 可変長整数 | varint、StreamVByte、Simple-8b |
| L.ent | エントロピー符号 | Rice、canonical Huffman、rANS/tANS、Elias-Fano、Interpolative、Wavelet tree |
| A.ckpt | ランダムアクセス用の索引 | 128 行ごとのチェックポイント、run の再開索引、ビット位置表。どの段にも付く属性 |

T と S は何段でも重ねられ、葉は L、A は任意の段に付く属性。

## 2. 68 方式の分解

`∘` は外 → 内の順（左が論理値に近い）。`?` はコメントがなく、名前と周辺のコードからの推測。

| # | 方式 | 分解 |
|---:|---|---|
| 0 | Plain | L.fixed(64) |
| 1 | Const | S.const |
| 2 | Rle | S.rle(値: 生, 長さ: 生) |
| 3 | ForBp | T.for ∘ L.fixed(byte) |
| 4 | Dict | S.dict ∘ L.fixed(bit) |
| 5 | DeltaFp | T.d1 ∘ L.fixed(bit) ＋ A.ckpt（ソート済み入力） |
| 6 | Bitmap | S.bool |
| 7 | XorFor | T.xor ∘ T.for ∘ L.fixed(bit) |
| 8 | BitWeave | T.for ∘ L.fixed(bit) |
| 9 | EliasFano | L.ent(Elias-Fano)（単調） |
| 10 | Wavelet | T.for ∘ L.ent(wavelet) |
| 11 | DeltaFor | T.d1 ∘ T.for ∘ L.fixed(byte) ＋ A.ckpt |
| 12 | DeltaBitweave | T.d1 ∘ T.for ∘ L.fixed(bit) ＋ A.ckpt |
| 13 | ByteSlice | T.for ∘ L.slice |
| 14 | Gorilla | T.xor ∘ L.var(先頭・末尾ゼロの省略) |
| 15 | Fsst | S.str(FSST) |
| 16 | Pfor | T.for ∘ S.patch(外れ値) ∘ L.fixed(bit) |
| 17 | DdRice | T.d2 ∘ T.zz ∘ L.ent(Rice) ＋ A.ckpt |
| 18 | Chimp | T.xor ∘ L.var(Chimp) |
| 19 | DeltaVarint | T.d1 ∘ T.zz ∘ L.var(LEB128) ＋ A.ckpt |
| 20 | Alp | S.patch ∘ T.dec(共通 e) ∘ {Const / Rle / Dict / BitWeave} |
| 21 | FrontCode | S.str(前方一致の圧縮) ＋ A.ckpt（単調フラグ） |
| 22 | OpDict | S.dict(順序保存) ∘ L.fixed(bit) |
| 23 | RleDict | S.rle ∘ S.dict（値側に辞書） |
| 24 | Freq | S.patch(最頻値 1 個) ∘ 内側の葉 |
| 25 | RleX | S.rle(値: 内側の葉, 長さ: 内側の葉)（深さ 1） |
| 26 | DictX | S.dict(コード: 内側の葉, 表: 生 または FSST)（深さ 1） |
| 27 | Arith | T.model(等差) ∘ S.patch ∘ 内側の葉 |
| 28 | Sparse | S.patch(NULL 以外の位置) ∘ 内側の葉 |
| 29 | AnsFor | T.for ∘ L.fixed(byte) ∘ L.ent(rANS) |
| 30 | OpRle | S.rle ∘ S.dict(順序保存) |
| 31 | XorForC | T.xor ∘ T.for ∘ L.fixed(bit) ＋ A.ckpt |
| 32 | GorillaC | T.xor ∘ L.var ＋ A.ckpt |
| 33 | ChimpC | T.xor ∘ L.var(Chimp) ＋ A.ckpt |
| 34 | PBitS | ? T.for ∘ L.slice(ビット単位。集約用) |
| 35 | Interp | L.ent(Interpolative)（単調）＋ A.ckpt |
| 36 | RleBp | S.rle(値: T.for(最小値) ∘ L.fixed(bit), 長さ: L.fixed(bit))（`EncRleBpI64` で確認済み） |
| 37 | DeltaPfor | T.d1 ∘ T.for ∘ S.patch ∘ L.fixed(bit) |
| 38 | WaveletR | ? T.for ∘ L.ent(wavelet) ＋ A.ckpt（順位表あり） |
| 39 | Qpp | ? T.model(2 次式) ∘ S.patch |
| 40 | Bp128 | T.for(128 行) ∘ L.fixed(bit, 128) |
| 41 | Rle8 | S.rle ∘ L.fixed(8 bit run) |
| 42 | RleDelta | ? S.rle ∘ T.d1（run 値の差分） |
| 43 | Chimp128 | T.xor(128 本の窓) ∘ L.var |
| 44 | AlpRdTans | T.dec(ALP-RD の左右分割) ∘ S.dict(左) ∘ L.ent(tANS) |
| 45 | Patas | T.xor(窓) ∘ L.var(バイト単位) |
| 46 | Wah | S.bool ∘ S.rle(ワード単位) |
| 47 | Pla | T.model(区分線形) ∘ S.patch |
| 48 | Simple8b | T.for ∘ L.var(Simple-8b) |
| 49 | RleIdx | S.rle(単調) ＋ A.ckpt(16 run ごと) |
| 50 | StreamVByte | T.for ∘ L.var(StreamVByte) |
| 51 | HuffDict | S.dict(順序保存) ∘ L.ent(Huffman) |
| 52 | D2Pfor | T.d2 ∘ T.for ∘ S.patch ∘ L.fixed(bit) |
| 53 | SimdFor | T.for ∘ L.fixed(bit, 4 レーン) |
| 54 | DeltaSimd | T.d1 ∘ T.for ∘ L.fixed(bit, 4 レーン) |
| 55 | S4 | T.d1 ∘ T.for(64 行) ∘ L.fixed(bit) |
| 56 | Topk | S.patch(上位 K) ∘ 符号長 1/3/… ビット |
| 57 | Sfor | T.fbits(非負単調) ∘ T.d1 ∘ T.for ∘ L.fixed |
| 58 | Mod | T.model(剰余アフィン) ∘ S.patch |
| 59 | TileDict | S.dict(64 行タイルの局所辞書) |
| 60 | ExpFor | T.fbits(全順序) ∘ (符号, 指数) でグループ ∘ T.for |
| 61 | SortDict | S.perm(グループ内ソート) ∘ T.d1 ∘ L.fixed |
| 62 | Lane | T.model(K 本のインタリーブ) ∘ S.patch |
| 63 | Postings | S.perm(転置: 値 → 行 ID 列) ∘ T.d1 ∘ L.ent(Rice) |
| 64 | Template | S.str(骨格 ＋ 数字列) ∘ 整数の内側の葉 |
| 65 | DStream | S.str(記号置換、可変長レコード) |
| 66 | FastPfor | T.for(ブロック局所) ∘ S.patch ∘ L.fixed(bit, SIMD) |
| 67 | DeltaFastPfor | T.d1 ∘ T.for(ブロック局所) ∘ S.patch ∘ L.fixed(bit, SIMD) |

TLCS 側の共有辞書（`TlcsColumnEncoding::kNarrowDict`）は S.dict(有効範囲 = 表全体) ∘ L.fixed にあたる。

## 3. 部品ごとの圧縮実行の規則

各部品に 2 種類の書き換えを持たせる。

- **述語の書き換え**: 外側（論理値に近い側）の述語を、子に対する述語へ書き換える。書き換えられない部品では、その位置でいったん展開する。
- **集約の書き換え**: 子の集約と重みに書き換える。

重ねがけした方式には外側から順に規則を当て、最初に「書き換え不可」になった位置で展開する。どこで展開するかは TinylambIR-High の最適化パスが決める。v0.1 の正式な契約は [40 §5](40-high-spec-v0.1.md)。

| 部品 | 述語 | 集約（COUNT / SUM / MIN / MAX / GROUP BY） |
|---|---|---|
| T.for | 定数を base だけずらす（順序保存） | SUM = base·n + SUM(子)、MIN/MAX は base を足す |
| T.d1 / T.d2 | 一般には不可（展開）。単調な列なら範囲述語を行の区間に変換（二分探索） | SUM は展開。COUNT は可。MIN/MAX は単調なら両端 |
| T.xor / T.fbits(XOR 系) | 不可（逐次展開。ゾーンマップのみ） | 不可 |
| T.fbits(全順序) | ビット列の比較に変換（順序保存） | MIN/MAX はビット列で求められる |
| T.dec | 共通の e なら仮数の整数範囲に厳密に変換（[40 §6.1](40-high-spec-v0.1.md)）。行ごとの e なら e のクラスごとに分ける | SUM は指数ごとの仮数の Int128 和（[40 §6.2](40-high-spec-v0.1.md) の定義による） |
| T.model | 不等式を i について解き、行の区間に変換 | 等差なら閉じた式。例外は別に足す |
| S.const | ブロック全体で真か偽か | 値 × n |
| S.dict | 辞書側で 1 回評価して通過表を作る。順序保存なら**コードの範囲**になる | コードのヒストグラム · 辞書。GROUP BY はコードで直接 |
| S.rle | run ごとに評価する | 値 × 長さ、COUNT = Σ長さ、GROUP BY は run 単位 |
| S.patch | 主と例外を別々に評価して合成する（主が単一値なら 1 回の判定） | 主の集約 ＋ 例外の集約 − 置き換えられた分 |
| S.perm | 述語はそのまま。ただし選択の位置を元の順序に戻す必要がある | **順序に依存しない集約は置換を無視できる**（SUM/COUNT/MIN/MAX/GROUP BY）。行の位置が必要な処理だけ逆置換する |
| S.bool | 2 値の判定とビットマップ | popcount |
| S.str(FSST 系) | 等値は定数を同じ表で符号化して比較（符号化が一意な場合に限る） | — |
| S.str(FrontCode) | 単調なら二分探索 | — |
| S.str(Template) | 骨格との一致 ＋ 数字列への整数述語に分解 | — |
| L.fixed | 詰めたまま SIMD で比較（BitWeave 型） | ビット幅ごとのアンパック ＋ 和 |
| L.slice | ビットスライスの比較 | popcount による SUM（ByteSlice の既存実装） |
| L.var / L.ent | 不可（展開のみ）。展開専用の葉として扱う | 不可 |

表の行数は約 20、演算は述語と集約の 2 種類なので、手で書く規則は**約 40 個**になる。現状の「68 方式 × 演算子ごとの手書き」より 1 桁少ない。

## 4. コーデックとの 3 段の契約

エンジンは、コーデックが提供するいちばん上の段を使う。

| 段 | コーデックが提供するもの | エンジン側でできること |
|---|---|---|
| L0 | `decode(block) → SoA`（ネイティブ、または WASM で同梱） | 何でも読める（互換性の床）。TinylambIR の `Opaque` 葉 |
| L1 | `filter(block, pred) → mask`、`partial_agg`、統計 | 圧縮したままの絞り込みと集約（Vortex の compute function と同じ考え方） |
| L2 | コーデックそのものを部品の木で表した定義と、その性質 | JIT がパイプラインにインライン展開し、書き換え規則で融合する |

## 5. 設計への含意

1. **新しい方式の追加は「部品の新しい組み合わせ」になる。** 既存の部品の組み合わせなら、規則が伝播して圧縮実行の経路も自動で手に入る。これまで手書きで埋めてきた「空きマス」は、合成で埋まる。
2. **新しい部品が要るのは、新しい数学的構造が入るときだけ。** そのときも、まず L0（展開のみ）で動かし、規則は後から足せる。
3. **エントロピー符号と XOR 系は展開専用の葉として扱う。** 本質的に逐次処理なので、代数的な規則は持たない。WASM で同梱する意味があるのはほぼこの層だけ。
4. **速度の要は、合成したものを JIT で融合すること。** 部品を順に呼ぶと中間配列ができて、手書きの融合版に負ける。TinylambIR-Low で部品をループとビット操作の単位まで下ろし、1 本のループに融合する。手書きの `kDeltaFastPfor` 並みの速度が出るかどうかが最初の検証項目になる。
5. **今の 68 方式は、部品の木を 1 つの番号に畳んだ別名として残せる。** 読み取り時に部品の木へ持ち上げる（[40 §3.1](40-high-spec-v0.1.md)）。

## 6. 残っている確認

- `?` を付けた方式（PBitS、WaveletR、Qpp、RleDelta）の分解を実装を読んで確定する（RleBp は確定済み）。
- 手書きのカーネル（`Bp128RegionCountSum`、`RleDictRegionCountSum` など）と、部品の合成を JIT で融合したものを同じブロックで比べる。
