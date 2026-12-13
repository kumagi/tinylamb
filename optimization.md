# tinylamb の圧縮実行・JIT・JOIN 最適化の調査

2026-12-03、対象コミット `4cda462b6804`（`#L` 行アンカーは現行 HEAD へ再同期済み）。対象は通常の SQL から到達する分析系 SELECT と、その下にある TLCS、PaxChunk、relational executor、OOC pipeline、LLVM ORC。最優先の修正点は、**圧縮列の COUNT が、同値な AND の順序によって 0 件になる**こと。性能面では **混在形式のまま読むこと、復号した値の再利用、selection を演算子間で渡すこと**の三つに具体的な余地がある。

| 問い | 調査結果 |
|---|---|
| 67 形式を圧縮したまま走れるか | 列形式は ID 0〜67 の **68 種類**。形式ごとに圧縮・復号できることと、ある述語・集約をその形式の上で直接計算できることには差がある。ID 67 の圧縮済み 268 B が、実行入口によって 512 個の整数に戻る例を実測した。 |
| ループを融合するか | Q6 型の述語＋積和、Q1 型のグループ集約、展開済み INT64 の filter＋project＋SUM や filtered hash probe には実装がある。通常の pipeline は演算子ごとにバッチを渡し、NativeGrid の汎用複合述語は述語ごとに mask を更新する。 |
| predicate transfer が JIT に入るか | 計画時の等価推論、実行時のキー集合・Bloom 転送、限定形の GROUP BY 越しの双方向転送がある。転送先で dense bitset を圧縮データに当てる LLVM カーネルもある。転送先、順序、厳密性を決めるのは主に C++ で、適用可能な経路・キー型・フィルタ表現に制限がある。 |
| ANTI JOIN を filter に押せるか | NOT EXISTS 等の decorrelation、build 側の semi reduction、厳密な反所属判定を scan / 集約に組み込む限定形がある。一般の anti join が負のフィルタとして probe の圧縮スキャンまで届く仕組みは、調べた SQL 経路には見つからなかった。 |
| selection 後も圧縮列を保持できるか | できる。実装にも行番号・mask、辞書コードの選択、元チャンクを参照する gathered 列がある。一般の `DataChunk`、一部の不連続な FOR 選択、行への変換、spill でつながりが途切れる。 |

## 1. 正しさを先に直すべき箇所

### ブロック全通過の述語が先頭にあると COUNT が欠落する

TLCS に compact した `fact(id, k)` に、`id = 0..8191`、`k = id % 512` を格納した。各キーが16回現れるので、`k < 200` は **3,200件**。Release、LLVM 有効、1 worker での SQL の実測値は次のとおり。

| WHERE | 通常設定 | `TINYLAMB_DISABLE_PAX_JIT=1` |
|---|---:|---:|
| `id >= 0 AND k < 200` | **0** | 3,200 |
| `k < 200 AND id >= 0` | 3,200 | 3,200 |
| `k < 200` | 3,200 | 3,200 |

最初の SQL が `FusedDoubleFilterAggregateNativeGrid` に入ることをデバッガで確認した。zone map が `id >= 0` の全通過を証明するため、その述語の sub-region 記述子を取得しない。二番目の述語には記述子があり、処理すべき領域数は正になる。ところが COUNT(*) は集約列を持たず、行数を決めるコードは整数述語リストの**先頭**しか調べない。この組み合わせで `n == 0` のまま有効領域をスキップする。行番号を返す `FilterRowIndicesNativeGrid` にも同じ選び方がある。32,768 行の表でも、期待値 12,800 に対して 0 を再現した。[集約の記述子取得](expression/pax_jit.cpp#L10650)・[集約の行数決定](expression/pax_jit.cpp#L10710)・[行番号経路](expression/pax_jit.cpp#L11279)

API 単体でも確認した。実データが 0〜511 の1ブロックに正しい min/max を付け、同じ列の2述語（下限 0、上限 199）を渡した。下限を先にすると COUNT と返却行番号数はともに **0**、上限を先にするとともに **200**。このため、修正と回帰テストの対象には候補行の selection も含まれる。

**修正案**は、現在のブロックで最初に取得した有効な記述子列から各 sub-region の行数と開始位置を一度確定し、filter と aggregate の両方で共有すること。他の参照列も区切りが一致することを確かめる。全件通過、0件、未対応、読み取り失敗は個別に扱う。現在は記述子の取得失敗を `continue` する箇所や、集約列デコーダーの戻り値を破棄する箇所もある。これらはコード上の別の懸念で、上表の再現に必要な条件ではない。回帰テストには述語の順列、同一型の複数列、全通過と部分通過がブロックごとに変わる入力、短い最終領域を入れ、件数に加え、**通過した行番号とその順序**を照合したい。[NativeGrid の decode と集約](expression/pax_jit.cpp#L11031)

<details>
<summary>最小の SQL 再現手順（リポジトリルートから）</summary>

LLVM 有効のビルドと GoogleSQL パーサーがある環境で、次を実行する。変数 `b` はビルドディレクトリ。新しい一時ディレクトリにだけデータベースを作る。

```bash
b=build-tpcds-release
cmake --build "$b" -j8 --target tinylamb_tpcds_compare
d=$(mktemp -d)
python3 - "$d" <<'PY'
import pathlib, sys
p = pathlib.Path(sys.argv[1])
(p / "manifest.tsv").write_text("fact\tII\t8192\tCREATE TABLE fact (id INT64, k INT64)\n")
(p / "fact.tsv").write_text("".join(f"{i}\t{i % 512}\n" for i in range(8192)))
for name, pred in [("ab", "id >= 0 AND k < 200"), ("ba", "k < 200 AND id >= 0"), ("b", "k < 200")]:
    (p / name).write_text("SELECT COUNT(*) FROM fact WHERE " + pred)
PY
"$b/tinylamb_tpcds_compare" "$d/db" --load-compact "$d"
printf '%s\n' ab ba b | "$b/tinylamb_tpcds_compare" "$d/db" --serve "$d" 1
printf '%s\n' ab ba b | TINYLAMB_DISABLE_PAX_JIT=1 "$b/tinylamb_tpcds_compare" "$d/db" --serve "$d" 1
```

</details>

## 2. ストレージから SQL までの経路

**書き込み時。** `PaxChunk::Scheme` の最大値は `kDeltaFastPfor = 67`、`kPaxSchemeCount` はその値＋1。行グループは最大 1,024 行で、native block 内でも sub-region ごとに異なる形式を持てる。数値の adaptive encoder は分布を調べ、候補サイズ、decode cost、アクセスヒント、必要な索引の費用を使って選ぶ。定数や完全な等差数列には早期決定がある。native writer は直前の採用形式を最大32小領域にわたり再利用でき、再適用できないときなどに候補を選び直す。従ってファイルが常に最小バイト数になるという保証も、読み取り時の LLVM カーネルに最適な形式になるという保証もない。[列形式](table/pax_chunk/pax_chunk.hpp#L114)・[個数と hint](table/pax_chunk/pax_chunk.hpp#L2558)・[候補の採点](table/pax_chunk/pax_chunk_encode.cpp#L9694)・[native writer](table/pax_chunk/pax_chunk_encode.cpp#L12214)

**物理表現。** TLCS の外側の形式と PaxChunk の内側の形式は二階層になっている。TLCS writer は narrow dictionary を先に試す。たとえば低 NDV の DOUBLE が narrow dictionary、高 NDV の隣の列が `kPaxNativeNumeric` になり得る。native のほか、外側には FOR、raw、従来の文字列・数値圧縮などがある。インメモリの LSTable は読み込み済み列から native block を追加して予算に載せる経路も持ち、展開列と圧縮列が同居し得る。圧縮データの所在、作るための一時メモリ、実行時にどちらを読むかは別々に計測する必要がある。[TLCS の形式](table/tlcs_file.hpp#L71)・[writer の優先順](table/tlcs_file.cpp#L1177)・[メモリ上の native block 作成と課金](table/lstable_bridge.cpp#L2530)

| SQL からの入口 | 速い場合 | 値に戻る箇所・適用条件 |
|---|---|---|
| 通常の SELECT / ORDER BY | 形が合えば direct TLCS scan / TopN。ディレクトリ・block 統計で除外し、TopN は勝者の payload を後読みできる | direct scan の通常出力は `DecodeBlockColumnsWithOptions → matching_rows → AppendDecodedColumnRows → DataChunk`。単純な SELECT でも選択された実行器を確認する必要がある。[SQL の分岐](query/sql_engine.cpp#L1478)・[scan](executor/columnar_tlcs_scan_executor.cpp#L653)・[TopN の勝者](executor/columnar_tlcs_scan_executor.cpp#L1600) |
| grouped SQL / relational executor | typed scalar のメタデータ MIN/MAX、辞書、線形和などを先に試す。条件が合う単一の COUNT または DOUBLE 集約は native grid 上で filter＋aggregate | この Pax JIT 分岐の既定下限は4,096行。DISTINCT、抽出不能な述語・OR、対象列の unsigned や NULL などで外れる。必要列の全ブロックに native 表現がそろわない場合は既存の full PaxChunk を試し、必要なら行と SortedRun を経由して構築・キャッシュする。新規構築の既定上限は1,000万行。Q1 型は別入口から full PaxChunk を要求する。[SQL のルート選択](query/sql_engine.cpp#L4655)・[scalar の gate](executor/detail/typed_stream_aggregate_direct.cpp#L2993)・[grid と再構築の選択](executor/detail/typed_stream_aggregate_direct.cpp#L3288)・[再構築](table/lstable_bridge.cpp#L1214)・[Q1](executor/detail/typed_stream_aggregate_direct.cpp#L5398) |
| relational の TLCS 並列スキャン | ブロック除外 → Stage 1 でキー/範囲を mask 化 → Stage 2 で残余述語 → Stage 3 で payload を gather。追加の dense RF と範囲を AND できる | clean な TLCS、列型、メモリ、出力形に依存。Stage 1 が扱えないと述語列を復号する。少数ヒットの payload は列単位で sparse gather を試し、不適格な列だけ block decode に戻る場合もある。[可視性の gate](executor/detail/columnar_tlcs_predicates.cpp#L52)・[Stage 1](executor/detail/parallel_table_scan.cpp#L4035)・[Stage 3](executor/detail/parallel_table_scan.cpp#L5530) |
| OR を含む relational の scan | 各枝に共通する必要条件を抽出し、native grid または full PaxChunk から候補行番号を返す | この分岐は生存率が 1/4 以下なら行を構築して元の述語を再検査する。1/4 を超えると通常経路に進むので、先に行番号を全件計算した費用が残る。lazy block では選択行があるブロックの必要列を展開し得る。[入口](executor/detail/parallel_table_scan.cpp#L1309)・[採否と行構築](executor/detail/parallel_table_scan.cpp#L1849) |
| pipeline / OOC | 適用済み filter の除去、worker への filter 移動、専用 fused sink、ソート・ハッシュ等の spillable sink | 一般の FilterOp と ProjectOp は別々に `Process` される。未移植の plan は既存 executor を source にする。メモリ制限や always-spill は grouped SQL の経路選択にも影響する。[lowering](executor/pipeline_lowering.cpp#L1523)・[fallback](executor/pipeline_lowering.cpp#L3261)・[実行ループ](executor/detail/pipeline/pipeline_ir.cpp#L293) |
| storage fragment / PaxChunk の C++ カーネル | metadata、索引、run、block bracket だけで答える演算がある。形式別 quote と decode 推定もある | `FullScan::ExecuteLSTableFragment` はソース上で test-only。制限行数・射影・ロック・MVCC の契約を接続していない。この入口やストレージ単体の benchmark から一般 SQL の JIT 採用は判定できない。[fragment の見積り](table/fragment/fragment.cpp#L1685)・[FullScan の制約](executor/full_scan.cpp#L664) |

LLVM ORC はビルド時に有効で LLVM が見つかったときに入る。通常の式 JIT も独立に存在する。`JitBranchlessProgram` は対応する signed INT64 bytecode の AND/OR、CASE、COALESCE 等を一つのループ本体に落とせるが、呼び出し側が渡すのは値配列と NULL 情報。圧縮されたビット列を入力にする `PaxCompressedJit` とは ABI が異なる。[CMake](CMakeLists.txt#L626)・[式 JIT](expression/jit.hpp#L257)・[Selection からの呼び出し](executor/selection.cpp#L600)

## 3. 68 形式のどこで復号が起きるか

判断に使った境界は「**元の列を値配列に書き出したか**」。ビットパックした値をレジスタで unpack してすぐ比較する処理、辞書エントリを一度読む処理、集約状態を書き込む処理では、列全体の値配列は作らない。一方、1,024行以下の L1 向け scratch でも、全値を書き出して再走査すればその領域は復号済みである。

| 入力・演算 | 直接計算できる例 | 復号に戻る境界 |
|---|---|---|
| INT64 の range → mask | BitWeave はパックされた offset を比較。1/2/4/8 bit 用 SWAR/SIMD もある。ForBp は幅別ロード。Dict/OpDict は小辞書を通過コードの bitmap にする。Bitmap・Const には値列を作らず決着する場合がある | native の `FilterMaskSubRegion` で専用分岐に入らないと universal IR が `DecodePaxSubRegionNumeric` で `i64[1024]` を作って走査する。辞書 mask の上限は64エントリ。Plain の直接ロードは余分なコピーを省くが元データ自体は非圧縮。[mask の分岐](expression/pax_jit.cpp#L8953)・[SIMD](expression/pax_jit.cpp#L1758)・[universal IR](expression/pax_jit.cpp#L5100) |
| INT64 の range → COUNT/SUM | native block の Const、BitWeave、ForBp、Plain、RLE、Bitmap、RleDict/OpRle など。PaxChunk 入口には小辞書、EliasFano、例外なし Lane や Arith を扱う追加の分岐がある | 同じ ID でも native block 用、PaxChunk 用、dense RF 用は別 dispatcher。たとえば ID 67 はストレージの C++ カーネルなら128行ブロックの min/max と sum を使い、境界だけ差分を再生できる。native の JIT 付き COUNT/SUM では今回 universal decoder に入った。[block](expression/pax_jit.cpp#L9352)・[PaxChunk](expression/pax_jit.cpp#L5950)・[ID 67 のブロック集約](table/pax_chunk/pax_chunk_scan.cpp#L1241) |
| DOUBLE の range / SUM | 例外なし ALP で境界を整数の仮数に変換でき、内側の BitWeave が適合すれば mask を直接生成。融合集約では内側の Const / ForBp / BitWeave / 小辞書等からも読める | `FilterCountSumDoubleBlock` は正常な block でも汎用 decode＋生成ループを使う。ALP 直接 mask と ALP の単列 SUM は同一の対応範囲ではない。grid の汎用積和も、通過した領域の各集約列を丸ごと展開する枝を持つ。[ALP の境界変換](expression/pax_jit.cpp#L6982)・[native mask](expression/pax_jit.cpp#L9158)・[block SUM](expression/pax_jit.cpp#L9853)・[grid 集約](expression/pax_jit.cpp#L10927) |
| VARCHAR の EQ/IN、LIKE、GROUP BY | 小さい Dict/OpDict は entries を照合し、各行では code mask を参照する。限定した contains/LIKE＋COUNT は DStream の記号上で照合し、一致したキーだけ展開する枝がある。Template の数字プレーンを group id に使う専用集約もある | 汎用 VARCHAR IN の IR は C++ の `MatchPaxSubRegionVarcharIn` を呼ぶ薄い wrapper。この helper は全行の bytes と ends を作ってから各候補文字列と比較する。DStream や Template に専用 GROUP BY があっても、同じ形式の任意の IN が直接評価されるわけではない。[IN の生成コード](expression/pax_jit.cpp#L5456)・[照合前の展開](table/pax_chunk/pax_chunk_encode.cpp#L13222)・[DStream](expression/pax_jit.cpp#L15187)・[Template](expression/pax_jit.cpp#L16260) |
| dense membership / sparse gather | RF は BitWeave・ForBp の LLVM、辞書コード対応、RleBp/RleDelta の run、Freq/Arith/Lane の構造を利用する枝を持つ。数値 gather は無ヒット領域を飛ばし、Const、RleBp、または少数ヒットで point-read が安い形式を特別扱いする | 例外値の内側だけ復号するケースもある。gather の一般枝はヒットした小領域を丸ごと復号する。選んだ行だけを**出力**することは、選んだ行だけを**読んだ**ことを意味しない。VARCHAR の `kPaxNativeVarChar` 用汎用 TLCS decode には選択行を渡していない。[構造別 membership](expression/pax_jit.cpp#L11514)・[dense bitset](expression/pax_jit.cpp#L11769)・[数値 gather](table/pax_chunk/pax_chunk_encode.cpp#L12608)・[文字列 decode](table/tlcs_file.cpp#L2419) |

### テスト名と実際のカーネルの差

`All68SchemesDirectCompressedJitParity` は1入力512行で形式を要求し、スカラー結果との一致や `rgs_fallback == 0` を検査する。これを Debug バイナリで実行し、各 API 呼び出しの前後で区切って、実際の `blk.subs[0].scheme`、payload 長、`DecodePaxSubRegionNumeric` と `MatchPaxSubRegionVarcharIn` への到達を GDB で数えた。[テストのデータと assert](expression/pax_jit_test.cpp#L521)

| API でテストした演算 | 要求したケース数 | 汎用復号 helper に到達したケース数 |
|---|---:|---:|
| INT64 の COUNT/SUM | 52 | 45 |
| INT64 の range mask | 52 | 47 |
| DOUBLE の COUNT/SUM | 13 | 13 |
| DOUBLE の range mask | 13 | 11 |
| VARCHAR の IN count | 8 | 8 |

この数字の分母は**当該テストの入力ケース数**。SQL ワークロード上の発生率ではない。INT64 の辞書に512個、VARCHAR の辞書に120個の異なる値を与えるケースがあり、辞書 mask の64エントリ上限を超える。一方、小辞書向けには別の parity テストもある。native の Const を C++ で処理した場合にも `rgs_jit_executed` を増やす枝があり、`rgs_fallback == 0` からは「LLVM が直接評価」「一度も展開していない」のどちらも判定できない。[Const の計上](expression/pax_jit.cpp#L8975)・[汎用カーネルの計上](expression/pax_jit.cpp#L9123)・[小辞書テスト](expression/pax_jit_test.cpp#L211)

**形式の実測範囲**は62種類。次の表は同じテストの INT64 COUNT/SUM、DOUBLE COUNT/SUM、VARCHAR IN について、共有 ID を各型にも記したもの。これで要求された68 ID を追跡できる。右列の「到達」はその形式の他の演算まで含む分類ではない。

| 演算 | 実際に生成された形式（ID）・要求との差 | helper 到達 |
|---|---|---|
| INT64 COUNT/SUM | Plain 0、Const 1、Rle 2、ForBp 3、Bitmap 6、BitWeave 8、RleDict 23 | なし |
| 同上 | Dict 4、DeltaFp 5、EliasFano 9、Wavelet 10、DeltaFor 11、DeltaBitweave 12、ByteSlice 13、Pfor 16、DdRice 17、DeltaVarint 19、OpDict 22 | あり |
| 同上 | Freq 24、RleX 25、DictX 26、Arith 27、Sparse 28、AnsFor 29、PBitS 34、Interp 35、DeltaPfor 37、WaveletR 38、Qpp 39、Bp128 40、Rle8 41、RleDelta 42 | あり |
| 同上 | Wah 46、Simple8b 48、RleIdx 49、StreamVByte 50、HuffDict 51、D2Pfor 52、SimdFor 53、DeltaSimd 54、S4 55、Topk 56、TileDict 59、SortDict 61、Lane 62、FastPfor 66、DeltaFastPfor 67 | あり |
| DOUBLE COUNT/SUM | Plain 0、XorFor 7、Gorilla 14、Chimp 18、Alp 20、XorForC 31、GorillaC 32、ChimpC 33、Chimp128 43、AlpRdTans 44、Patas 45、ExpFor 60 | あり |
| VARCHAR IN | Plain 0、Dict 4、Fsst 15、FrontCode 21、OpDict 22、DictX 26、Template 64、DStream 65 | あり |
| この入力で要求形式にならなかった6種類 | OpRle 30、RleBp 36、Pla 47、Mod 58、Postings 63 は実際は Arith 27。Sfor 57 は実際は Alp 20 | 要求した ID の経路は未検証 |

ID 67 の例では入力整数 4,096 B に対して payload は **268 B**。圧縮自体は効いている。範囲付き COUNT/SUM の IR がその領域を **512 個の INT64** に展開してから比較した。反対に BitWeave はこの入力で同じ helper を呼ばなかった。形式を強制してもデータ分布が不適格なら adaptive choice を返す仕様なので、テストに実 ID の assert と形式別 fixture を加える価値がある。[encoder の force 不適用処理](table/pax_chunk/pax_chunk_encode.cpp#L10500)・[生成 IR の scratch と decoder 呼び出し](expression/pax_jit.cpp#L5003)

## 4. ループ融合と SQL での到達性

| 経路 | 同じループで処理するもの | 残る境界 |
|---|---|---|
| PaxChunk の Q6 / Q1 型 | Q6 の専用形は INT64 の範囲と例外なし ALP＋BitWeave の DOUBLE 条件、積和を生成ループにまとめる。Q1 の専用形は辞書コードの group slot へ複数の集約を更新する | 型、列対応、述語数、幅、NULL、GROUP BY の形が合う場合。Q1 の SQL matcher は HAVING、LIMIT、DISTINCT 等でも外れる。[Q6 の gate](expression/pax_jit.cpp#L8300)・[Q1 カーネル](expression/pax_jit.cpp#L7942)・[SQL matcher](executor/detail/typed_stream_aggregate_direct.cpp#L5407) |
| native grid の複合 filter＋aggregate | 一つの block 作業にまとめ、空の mask なら後続の列を省略。COUNT は生存数だけでよい。例外なし ALP の集約列には専用生成コードがある | `str_preds → int_preds → dbl_preds → aggregate` の別ループ。同じ列を複数の述語と集約が参照すると、descriptor の抽出・unpack・decode を重複し得る。full PaxChunk の Q6 専用ループを自動的にここでも選ぶ構造ではない。[NativeGrid の mask と集約](expression/pax_jit.cpp#L10710) |
| star join / GROUP BY | clean な fact TLCS と 2〜5 次元の等結合、dense LUT / bitset、任意の局所整数範囲、1〜4個の COUNT/SUM/AVG に専用経路。選ばれた fact 行だけで追加次元を調べる | `FusedStar2DimAggBlock` は C++ の段階処理と一部の LLVM カーネルを組み合わせる。複数の key/gid/hit 配列を使う枝、対象小領域を展開する枝もある。SQL matcher は既に spill した次元や `anti_unmatched_only` 等を除外する。[SQL 側の条件](executor/detail/analytics_factorized_join.cpp#L10532)・[block の実装](expression/pax_jit.cpp#L14309) |
| 一般 pipeline の例外 | `TryFuseFilterProjectSum` は signed INT64 の単純比較＋affine 射影＋単一 SUM を fused sink に置き換える。filtered hash probe は direct の生成ループと、選択行を compact して probe する方法を選べる | 入力は展開済みの `ColumnVector`。NULL・overflow の安全性、JOIN の形や warm-up が条件。すでに filter が worker に移って FilterOp が残っていないと SUM の matcher の条件も変わる。[SUM の matcher](executor/pipeline_lowering.cpp#L1005)・[バッチごとの安全判定](executor/pipeline_lowering.cpp#L942)・[hash probe の選択](executor/detail/pipeline/ooc_hash_join_sink.cpp#L3043) |

**同じ SQL でも物理入力で経路が変わった。** 32,768 行の `fact` を TLCS に compact し、`SUM(price * discount) WHERE id >= 4096 AND id < 8192 AND discount >= 0.5` を実行した。`id=i`、`k=i%512`、`price=(i%1600)/4`。同じ Release バイナリの各ケースを新規プロセスで起動し、SQL から到達した関数を GDB で確認した。値はどちらも入力から独立に計算した和に一致した。

| discount の分布 | 結果 | 通った経路 |
|---|---:|---|
| `(i%4)/4` | 270,272 | `GetOrBuildFullPaxChunk` → `FusedDoubleFilterAggregate`。ALP 集約カーネル取得に4回到達。native grid 入口は0回。 |
| `(i%1024)/1024` | 293,730.75 | `FusedDoubleFilterAggregateNativeGrid` に1回、`DecodePaxSubRegionNumeric` に36回到達。full PaxChunk 入口は0回。 |

この例で「native grid を使った」は、全表の再構築を回避したことを示す。圧縮列を直接融合して処理できたかは別の観測が必要になる。関数への到達回数は処理時間や CPU の占有率ではない。[SQL からの選択](executor/detail/typed_stream_aggregate_direct.cpp#L3317)・[実験ドライバー](benchmark/tpcds_compare.cpp#L355)

## 5. Predicate transfer と ANTI JOIN

### どこで述語が動くか

| 段階 | 実装と範囲 |
|---|---|
| 計画時 | Cascades に等号の推移、型に配慮した不等号推論、inner join の動的フィルタ候補追加がある。候補追加は二関係、probe に基表 scan があること等で制限する。物理規則は build の推定行数が probe の1/4以下、または小 build（1,024以下）と大 probe（8,192以上）などで採算を判定する。[論理規則](plan/cascades_predicate_rules.cpp#L792)・[推移](plan/cascades_predicate_rules.cpp#L1057)・[採算](plan/implementation_rules.cpp#L2489) |
| 通常の hash join | build 結果から厳密集合、dense bitset、min/max＋Bloom などを作る。追跡上限を超えると min/max に退避することもある。OOC lowering の通常の動的フィルタは単一キー inner equijoin、null-safe なし。子に publish できなければ join 自身で検査する。EXPLAIN の `published=scan/join` と probe 行数が両者を区別する。[構築](common/runtime_filter.cpp#L568)・[lowering](executor/pipeline_lowering.cpp#L2300)・[publish と計上](executor/detail/pipeline/ooc_hash_join_sink.cpp#L1630) |
| 複数 join の relational 経路 | `BuildInput` は型と符号が適合する等値列の同値類を union-find で作り、読み込み済みの関係から未読の関係へキー領域を渡せる。複数列への追加 RF、厳密な PK の存在判定を完了した場合の join 省略もある。使える領域はロード順、spill、projection、残余条件などに依存する。[同値類](executor/detail/build_input.cpp#L1763)・[転送元選択](executor/detail/build_input.cpp#L5020)・[PK 吸収](executor/detail/build_input.cpp#L5925) |
| GROUP BY 越し | `ProveGroupedTransfer` で保存される基表キーと飛ばす計算の安全性を確認する。適格な grouped CTE の連鎖では最大4列の tuple fingerprint の Bloom を送り、逆向きにも保存側キーから build 側を絞れる。版、未コミットの変更、overflow・例外を隠す可能性、メモリなどを考慮する。この経路には `transfer_seed_rows / transfer_scan_tested / transfer_scan_rejected` がある。[適格性](executor/relational_grouped_cte_joins.cpp#L277)・[順方向](executor/relational_grouped_cte_joins.cpp#L612)・[逆方向](executor/relational_grouped_cte_joins.cpp#L731) |
| 圧縮スキャンでの消費 | TLCS Stage 1 は dense な RF、追加 RF、同一列の上下限をまとめた range を圧縮列の mask にできる。ビット幅別 dense lookup は LLVM。run 処理、NULL 除外、複数 mask の順序づけや fallback は C++ も担う。非 dense の Bloom や tuple filter も同じ LLVM ループに入るという一般則はない。[適格判定と範囲統合](executor/detail/parallel_table_scan.cpp#L4135)・[実呼び出し](executor/detail/parallel_table_scan.cpp#L4727)・[生成される dense lookup](expression/pax_jit.cpp#L4229) |

既存の別コミットの実測では、TPC-DS SF1 Q78 の8コア中央値が転送無効 180.810 ms、順方向のみ 97.953 ms、双方向 37.535 ms。対してこの規則に入らない Q51 には同様の改善がない。今回のコミットの速度推定には使わず、転送を一般化する際の A/B ケースとして使える。[既存の測定条件と結果](docs/jit_profile.md#L853)

### ANTI の三つの最適化は効く向きが違う

1. **JOIN への変換。** 条件を満たす相関 NOT EXISTS は anti に decorrelate できる。単一キー NOT IN は両キーの非 NULL を証明できれば通常 anti、それ以外では null-aware anti を使う形がある。外部結合の右列がマッチ時に非 NULL と証明できるときの `LEFT JOIN … WHERE right.key IS NULL`、途中の INNER が右列に依存しない形も規則化されている。これは anti という実行候補を得る段階。[subquery 抽出](plan/optimizer.cpp#L2922)・[NULL 判定](plan/optimizer.cpp#L3121)・[outer-to-anti](plan/cascades.cpp#L6568)・[INNER 越し](plan/cascades_aggregate_rules.cpp#L1283)
2. **probe → build の縮小。** Hash Semi Reduction は probe の distinct domain を先に取り、build を必要キーに制限・重複除去して membership 表を小さくする。semi と anti の双方にあり、採算やメモリ上限で退避する。これだけでは probe 側を早期に捨てられない。[規則の方向](plan/cascades_predicate_rules.cpp#L932)・[OOC の pre-build](executor/pipeline_lowering.cpp#L2325)・[テスト](executor/hash_semi_reduction_test.cpp#L748)
3. **build → probe の反所属判定。** 認識可能な EXISTS/NOT EXISTS をキー集合にして基表の selection へ渡す経路、`TryExecuteSingleTableMembershipScalarAgg` が NOT IN の厳密な dense set と単純比較を走査・集約に組み込む経路、LEFT の未マッチ行だけを grouped join で処理する経路がある。前者では `FlatIntSet::Contains` やペアキーの厳密照合を利用し、後者の scalar 専用ループは `int_cells` を読む。複数の EXISTS を先に減らす経路には基表をロード**後**に `FilterRelation` するものもある。一般 TLCS Stage 1 は negated membership を正の RF として採用しない。[EXISTS のコンパイル](executor/detail/scan_filter.cpp#L3620)・[columnar selection](executor/detail/parallel_scan_filter.cpp#L1230)・[scalar NOT IN](executor/relational_scalar_counts.cpp#L2298)・[未マッチ行の融合](executor/detail/fused_grouped_join.cpp#L3554)・[ロード後](executor/detail/build_input.cpp#L5856)・[scan 側の除外](executor/detail/parallel_table_scan.cpp#L1209)

32,768行の fact とキー `0,4,…,252` の64行の dim で、`COUNT(*) WHERE NOT EXISTS (SELECT 1 FROM dim d WHERE d.k=f.k)` は28,672件。実行ログでは fact の scan に RF はなく、後で読んだ dim に512キーの RF が付き、EXPLAIN ANALYZE の `peak_intermediate_rows` は32,768。この SQL で fact が圧縮負フィルタを通ったとはいえない。一方、4 と NULL を含む別の build に対する NOT IN は0件で、実行計画に `early_termination=build_contains_null` が出た。[null-aware 実装](executor/detail/pipeline/ooc_hash_join_sink.cpp#L3131)・[membership の NULL 処理](executor/detail/scan_filter.cpp#L5753)

**押し下げ可能な条件。** 通常の単一 `=` の NOT EXISTS で build 完了、条件がキーだけ、厳密集合を持つなら、一致を証明した行を scan 側で落とせる。probe NULL は残す。Bloom の negative は確実な非所属なので通常 anti の採用を早く確定できる。positive には偽陽性があるため Bloom のビット反転で行を捨ててはいけない。追加の ON 条件がある場合は、キーの一致は候補に過ぎず、少なくとも一つの build 行で残余述語の成立を確認する。単一列の WHERE NOT IN は build が空なら NULL probe も通り、非空で NULL があればどの probe も通らず、非空・NULL なしなら NULL probe は通らない。相関があれば空/NULL の判定単位は相関グループ。複合キーで「各列が集合に入る」を「タプルが一致する」に置き換えることもできない。[join kind の契約](executor/join_kind.hpp#L14)・[相関キーと NOT IN 制約](plan/optimizer.cpp#L3029)

## 6. selection、マテリアライズ、spill の境界

| 生産者 → 消費者 | フィルタ後の実体 | 次の改善点 |
|---|---|---|
| `FilterRangeNativeBlock` / `FilterDenseBitsetNativeBlock` → 次の述語 | 呼び出し元が持つ bitmap を上書きまたは AND。元列は保持できる。grid の `FilterRowIndicesNativeGrid` は昇順の行番号を別ベクトルに出す | 結果型は元列の所有権・有効期間を表現しない。複数述語・集約が同じ selection と圧縮列を受け取れるようにする。[mask](expression/pax_jit.cpp#L12009)・[行番号](expression/pax_jit.cpp#L11166) |
| relational `ColumnarColumn` → filter / join / CTE | Flat / Constant / Dictionary / FrameOfReference / Gathered。定数は定数のまま、辞書は選択されたコードだけ格納できる。同じ辞書の連続 slice なら借用でき、非連続 selection ではコードを `uint32_t` に詰め直す枝がある。gathered の再選択では共有 `(source chunk, row)` を合成する。columnar-only の `MaterializeRelation` は表自体を共有できる | FOR の借用は無選択の連続 slice 等に限られ、不連続なら値へ展開する場合がある。異なる辞書や型の混在、所有者の異なるチャンクの連結では flat 化することがある。5種類の列表現には任意の native sub-region を保持する tag がない。[列と所有者](executor/detail/columnar_table.hpp#L87)・[コード選択・FOR の条件](executor/detail/columnar_table.cpp#L1057)・[gather 合成](executor/detail/parallel_scan_filter.cpp#L1969)・[表の共有](executor/detail/relation.cpp#L1003) |
| join / TopN の遅延 materialization | columnar join には左右の payload を元チャンクの行番号で参照する経路がある。`LateMaterializationJoin` は RowPosition や等値キーで遅れて payload を取得する。TopN にも順位確定後に勝者の列を読む経路がある | 行番号の保持、キーでの再探索、native バイト列の保持では必要 I/O が異なる。join による複製・順序変更・外部結合の NULL 補完も表せる参照が必要。[columnar join](executor/detail/columnar_join.cpp#L2689)・[RowPosition の解決](executor/late_materialization_join.cpp#L326)・[TopN](executor/columnar_tlcs_scan_executor.cpp#L1600) |
| pipeline FilterOp → ProjectOp / sink | `SelectionVector` と `ValidityBitmap` 自体はある。一般の `AppendSelected` は選択結果を `AppendGather` 等で出力用 `DataChunk` にコピーし、射影は次のチャンクを書く。列は整数・倍精度・文字列・Value の所有配列と NULL 情報 | 列が既存の select にさらに filter を重ねるだけでも、次演算子の ABI は値列を要求する。型付き配列のコピー削減と圧縮形式の保持を別々に測る。[FilterOp / ProjectOp](executor/detail/pipeline/pipeline_ops.cpp#L158)・[AppendGather の利用](executor/selection.cpp#L600)・[ColumnVector](executor/data_chunk.hpp#L27) |
| spill / CTE 再読 / 行出力 | OOC の DataChunk frame は値、NULL、位置、型等をシリアライズして再生成する。relational の `EnsureRowsMaterializedChecked` は gathered の幅が膨らむ場合に行をストリームして spill できる | これらの frame には元の PAX payload と selection を対として復元する契約がない。任意の sort / window / distinct / CTE 境界でも参照を使うには snapshot の寿命、pin の予算、再読可能性を決める必要がある。[spill frame](executor/detail/ooc/chunk_codec.cpp#L461)・[幅広 gathered の行化](executor/detail/relation.cpp#L211) |

## 7. 実装の優先順位と合格条件

優先順位は上の実測で余分な処理または誤答を確認した箇所から付けた。新しいカーネルの速度改善率は未測定。

| 順 | 変更候補 | 最初の対象と検証 |
|---|---|---|
| P0 | NativeGrid の領域境界・エラー伝播を共通化 | §1 の COUNT と行番号を修正。全通過と部分通過の入れ替え、NULL、最終端数、複数 worker、空の入力、壊れた記述子で、AST/通常 executor と件数・順序・Status を比較する。 |
| P1 | 実行した仕事を EXPLAIN ANALYZE に出す | `制約で除外した領域 / metadataだけ / 圧縮を直接処理したLLVM / 圧縮を直接処理したC++ / 復号後LLVM / 復号後C++` を区別。形式・演算・拒否理由ごとに入力/復号行数と bytes、scratch 書き込み、選択件数、辞書サイズ、再エンコード量、初回 compile 時間と cache hit を記録する。既存の RF、`PaxJitStats`、gather、転送のカウンタと合わせ、§3 の実測を計器だけで再現できるようにする。[既存の統計](expression/pax_jit.hpp#L18)・[TLCS のデバッグ集計](executor/detail/parallel_table_scan.cpp#L5817) |
| P1 | 全列 native を求める gate を block×列ごとの入力選択にする | まず §4 の同一 SUM に対し、native / TLCS narrow dict / FOR / flat を混在入力として処理する。未対応列だけ scratch 化。全表再構築回数、cold の時間、再エンコード bytes、追加 RSS を比較する。Q1 の full PaxChunk 依存も同じ方式で外せるか検証する。 |
| P1 | 圧縮列と selection を consumer まで運ぶ | relational の owner と gather を再利用し、まず `scan → filter → 列参照だけの project → COUNT/SUM` に導入。全件・空・連続範囲・疎な行番号・密な bitmap を扱い、再 filter は合成する。多数回のランダム参照や高いヒット率では一度の展開を選べるようにする。コピー bytes、元ページ/辞書の pin bytes、選択率 1/25/50/100% で確認。 |
| P1 | 汎用 native grid の同じ列への複数アクセスを除く | 同一列の上下限統合、descriptor の共有、pass mask と validity の語単位合成、復号が必要な場合の sub-region 内一回限りの再利用。次に `range + RF + 選択された measure の積和` を1つの消費ループにする。選択率に応じ、早期打ち切りに有利な段階評価も残す。§4 の36回を、異なる物理入力領域数と照合する。 |
| P1 | 厳密な負の membership を probe の scan に渡す | まず単一の非 NULL 整数キー、キー以外の残余なし、build 完了済みで exact/dense な NOT EXISTS。辞書なら code ごとに一度だけ採否を決定する。次に null-aware NOT IN を build 空・NULL フラグ付きで導入。偽陽性のある Bloom は確定通過と「要 probe」に分ける。duplicate、probe NULL、build NULL、外部結合、相関、spill 前後を差分検証する。 |
| P2 | 再利用できる圧縮演算を dispatcher 間で共有 | 第一候補は ID 66/67 の block min/max/sum、EliasFano の範囲、RLE 系の run、Postings の行集合、大きい辞書の multiword 通過表。文字列は同じ辞書の照合結果を再利用する。頻出の「形式×演算」を実データで選び、既存 C++ に委譲・LLVM 内で直接処理・小領域復号の3通りを比較する。一つの形式に一つの LLVM カーネルを割り当てる必要はない。[既存の bracket fold](table/pax_chunk/pax_chunk_scan.cpp#L1165)・[辞書述語キャッシュ](executor/detail/parallel_scan_filter.cpp#L896) |
| P2 | 転送方向・述語順・JOIN 順を物理コストで決める | build の時間、予想 reject 率、偽陽性率、圧縮形式ごとの検査/復号費用、fanout、spill を加味する。多段等値 JOIN の forward/reverse 転送を候補化。outer の保存側、相関、LIMIT、window、サンプリング、例外が観測可能な式は移動条件を明示する。Q78、効果のない Q51、選択率の低い build で OFF / 順方向 / 双方向の総仕事量を比べる。 |
| P2 | 集約・sort・window・CTE・spill に表現を引き継ぐ | GROUP/DISTINCT は同一辞書内で code 集約、局所辞書間は値の同一性を検証してコード変換。ORDER BY は順序保存が証明できる辞書だけ code 順で処理。TopN はキー＋位置を残して勝者だけ gather。spill は immutable な block を再取得できる場合の参照 frame と、独立に再読すべき場合の値または圧縮 bytes の frame を比較する。snapshot・辞書 owner の寿命を memory budget に課金する。 |
| P2 | compile と圧縮選択をワークロードに合わせる | ORC module は host CPU 向けに最適化し、幅・形別 cache は一部 thread-local、一部は共有 mutex 経由。cold/warm、1/複数 worker、NDV と幅の異なる連続 block で compile 待ち・code cache サイズを測る。writer の再探索間隔や読み取りキャッシュの導入は、圧縮率・build 時間・scan 時間を合わせて判断する。[LLVM 最適化](expression/pax_jit.cpp#L731)・[cache の例](expression/pax_jit.cpp#L3352) |

評価は **同じ結果を返す最速の方法**を基準にする。比較対象には圧縮直接 C++、圧縮直接 LLVM、復号済み vector、現行の再構築を含める。入力は混在形式、辞書 64/65 と 254/255、ALP 例外あり、NULL、NaN、signed/unsigned、異なる照合順序、疎密・局所性・偏りを振る。JOIN は多重度、selection は位置と順序、浮動小数と整数集約は丸め・overflow、短絡は元の例外の可観測性まで検査する。テールレイテンシと peak memory には seed 構築・compile・spill・再読を含める。保持した選択行数だけでは、読み取った payload や退避した bytes は分からない。

## 8. 検証範囲と再確認方法

- **Release、LLVM 有効。** 現作業ツリーで関連ターゲットをビルドし、PAX JIT、動的フィルタ、semi reduction、selection 等71件と、pipeline fusion、grouped predicate transfer、ColumnarTable 等19件の CTest が通過した。計90件。これらの既存テストを通過しても §1 の SQL は誤答する。
- **既設 Debug / TSan バイナリ。** 57件中、既定の一時領域での初回実行は spill の書き込み失敗等で5件失敗。一時領域を別にした再実行は55件通過。残る `HashSemiReductionSqlTest.LargeSemiAndAntiJoinKeepTheirCounts` と `HashSemiReductionExecutorTest.ParallelProbeScanAgreesWithTheSerialOne` に TSan の lock-order-inversion 報告が出た。PAX JIT テスト12件は通過。上の2件と §1 の因果関係は確認していない。
- **SQL と形式の観測。** SQL は `tinylamb_tpcds_compare --load-compact / --serve` を使用し、成功/失敗を関数名の推測だけで判定せず、結果と EXPLAIN ANALYZE または GDB の到達を照合した。§3 は `expression/pax_jit_test.cpp` の各呼び出し直前で `name` と `blk.subs[0].scheme` を記録し、その呼び出し内だけ helper の breakpoint を計数すると再現できる。§4 は `GetOrBuildFullPaxChunk`、二つの `FusedDoubleFilterAggregate*`、`DecodePaxSubRegionNumeric` が識別点。SQL 全体の JIT 直接実行率や TPC-H/DS 全クエリの現コミットでの速度比較は未測定。リポジトリの既存測定値はその旨を明記した。
- **切り替えの注意。** `TINYLAMB_DISABLE_PAX_JIT` は今回の scalar 分岐には効くが、TLCS Stage 1 の eligibility や専用 C++ 経路では別の gate を使う。`TINYLAMB_DISABLE_PAX_NATIVE_ENCODING` は書き込み時の選択で、既存の TLCS を変換しない。「JIT OFF」の計測では実際に無効になった入口と、使用したファイルの形式を記録する。[scalar の gate](executor/detail/typed_stream_aggregate_direct.cpp#L2993)・[Stage 1 の gate](executor/detail/parallel_table_scan.cpp#L4135)・[writer の gate](table/tlcs_file.cpp#L1177)

再実行用の Release テスト選択は以下のとおり。

```bash
b=build-tpcds-release
cmake --build "$b" -j8 --target pax_jit_test dynamic_filter_join_test hash_semi_reduction_test data_chunk_test pipeline_p3a_test relational_regression_test columnar_table_test
ctest --test-dir "$b" --output-on-failure -LE scale -j8 -R '^(PaxCompressedJitTest\.|DynamicFilterExecutorTest\.|DynamicFilterJoinTest\.|HashSemiReductionExecutorTest\.|HashSemiReductionSqlTest\.|SelectionVectorTest\.|RuntimeFilterScanTest\.)'
ctest --test-dir "$b" --output-on-failure -LE scale -j8 -R '^(PipelineP3aTest\.(FusedSumLowers|FilteredHashProbeSwitch)|RelationalRegressionTest\.PredicateTransfer|ColumnarTableTest\.)'
```
