# BtrBlocks を Tinylamb の永続列ストレージに実装する

設計案。対象はテーブルを列形式へコンパクションしたときの `.tlcs` と、その読み取り経路である。最初の実装は **1個の TLCS ブロックの1列**を単位とし、型付きの部分列へ再帰する選択器と、DOUBLE の Pseudodecimal を導入する。最初のマージ単位はディスク書式を変えずに動くメモリ内の参照実装とする。完了条件は、通常のコンパクションで選択された形式を、再起動後に全走査・射影・1行取得のどこからでも同じ値として読めること。サイズと速度の採用条件は最後に定める。

原典は Kuschewski、Sauerwein、Alhomssi、Leis の “BtrBlocks: Efficient Columnar Compression for Data Lakes”, PACMMOD 1(2), Article 118, 2023。以下の節・図表番号はこの論文に対応する。ファイル内のタグ、TLCS のバージョン、メモリ予算、導入順は Tinylamb 向けの提案である。相互運用可能な BtrBlocks ファイルの入出力は別の機能になる。[論文](https://doi.org/10.1145/3589263)・[著者の参照実装](https://github.com/maxi-k/btrblocks)

## 1. 論文から移すアルゴリズム

論文の狙いは、読み出すバイト数を減らし、かつデータが到着する速度に展開が追い付くようにすることにある。型と分布に合う軽い変換を組み合わせる。RLE の出力を丸ごと再圧縮する方式では得られない利点は、**値列と長さ列が別の分布を持ち、それぞれで別の方式を選べること**にある。

| §2.2、図3の方式 | 入力から出る部分列 | 展開の契約 |
|---|---|---|
| Raw / One Value | 元の値列、または単一値と件数 | 入力順にちょうど N 個を生成する |
| RLE | 連続する値を1個ずつ持つ列と正の run 長列 | 2列の件数が同じで、run 長の総和が N |
| Dictionary | 一意値の表と行順の code 列。文字列の表には長さとバイト列がある | `code[i]` の指す値を返す。表で同じ値を一度だけ持つ |
| Frequency | 最頻値1個、例外位置を識別する bitmap、例外値列 | 通常位置を最頻値で埋め、位置順に例外を消費する |
| FastBP128 / FastPFOR | 整数を小ブロックごとにビットパック。PFOR は大きい外れ値を別に持つ | 符号・幅を含め元の整数を復元する |
| FSST / Dict + FSST | 頻出する最大8バイトの部分文字列を1バイトの符号へ変換。ブロック全体の文字列または辞書プールに適用 | 同一のシンボル表で元のバイト列を復元する。辞書 code と FSST 符号は別の名前空間 |
| Pseudodecimal | DOUBLE を符号付き有効数字列、指数列、変換できなかった値の生ビット列へ分解 | 有効数字と 10 の負べきの積、または例外の64ビットを返す |
| Roaring | 論文では列の NULL 位置や内部の例外位置を保持 | NULL と例外は独立で、異なる座標系を取り得る |

§3 の例をたどる。`[3.5,3.5,18,18,3.5,3.5]` に RLE を選ぶと、長さ `[2,2,2]` は One Value、値 `[3.5,18,3.5]` は辞書 `[3.5,18]` と符号 `[0,1,0]` にできる。符号には整数パックを選べる。復号は符号→run 値→行の順。6行は説明用で、実際にこの短さで木のヘッダー代を回収できるという主張ではない。

## 2. Tinylamb での実装場所

| 経路 | 現状 | 実装判断 |
|---|---|---|
| PAX チャンク | 行グループは1,024行。`EncodeColumnAdaptive`、`EncodeInnerI64`、`kFreq`、`kRleX`、`kDictX`、`kFsst`、`kFastPfor`、DOUBLE の `kAlp` 等がすでにある。整数内部列の選択は限定された葉のサイズ比較 | 圧縮プリミティブと比較ベースラインの供給元。新しい TLCS デコーダーからベンチ専用 API を呼ばず、共有できるビットパック等だけを table 内の共通実装に切り出す。PAX の scheme 番号、BE のフィールド、行数上限を TLCS に流用しない。[方式定義](../table/pax_chunk/pax_chunk.hpp)・[選択器](../table/pax_chunk/pax_chunk_encode.cpp) |
| TLCS の書き込み | `WriteTlcsTempFile` → `BlockStaging` → `FlushStagedBlock`。列ごとに nullmap、データ、補助ストリームを置く。既定ライタのアクティブな符号化はテーブル共有の narrow 辞書（`kNarrowDict`）・`kFor`（フォールバック）と `kPaxNativeNumeric` (12) / `kPaxNativeVarChar` (13) であり、FOR / XOR / front dictionary / phrase table / Zstd 等は PaxNative 無効時・圧縮無効時・失敗時のレガシーフォールバックとして残っている | `FlushStagedBlock` の「選択前に書く」処理を分離し、列候補を確定してからファイルへ1回だけ書く。共有辞書の割当・凍結・集計は本番ブロックで一度だけ進め、サンプル試走から変更しない。[TLCS writer](../table/tlcs_file.cpp)・[既存コーデック](../table/tlcs_compression.hpp) |
| TLCS の読み取り | `ColumnMeta` と DirGroup、mmap / paged I/O、resident cache、点取得、lengths-only、選択行読みが共存する。ファイル内の辞書と `dict_mask` は複数ブロックから参照される | 新しい木は1ブロック内で閉じる。木のローカル辞書を他ブロックと同じ code だと仮定しない。初期実装は既存 `DecodedColumnChunk` に値を渡す。[読み取り API](../table/tlcs_file.hpp)・[TLCS 実行経路](../executor/detail/columnar_tlcs_fast_path.cpp) |
| 行位置・永続化 | TLCS の各ブロックは stub のページIDと行番号に対応し、上限は `RowPage::kMaxColumnarRows = 32768`。コンパクションは仮ファイル、ディレクトリ確定、公開の順序を持つ | 論文の既定64,000行に合わせてページを束ねない。同じ PID、slot、レイアウト世代、MVCC 可視性で読めることを優先する。[行数上限](../page/row_page.hpp)・[コンパクション](../database/database.cpp)・[復旧契約](recovery_invariants.md) |

## 3. サンプル選択と再帰

**論文の基準**（§3.1–3.2、図2–3、Listing 1）。各列ブロックで min/max、一意数、平均 run 長等を取り、適さない方式を除く。64,000行を重ならない10区間に分け、各区間からランダムな開始位置で連続64行ずつ、合計640行を試し圧縮する。個別の行をランダムに拾うと run が消え、先頭だけを取ると後半の分布を見落とす。圧縮率が最も良い方式で本体を符号化し、型付きの出力部分列に同じ選択を繰り返す。Listing 1 の RLE 疑似コードで子に渡す件数は、実装では元の N ではなく生成した run 数 R とする。既定深さは3、残り深さ0は Raw。平均 run 長が2未満なら RLE、一意数が件数の50%以上なら Frequency を候補から外す例が示されている。

**TLCS での選択手順（提案）**。初版は列挙順を固定し、書き手ごとの結果を再現できるようにする。

1. 有効性は既存の TLCS nullmap に記録する。木の値列は物理行と1対1にし、NULL 位置の値は固定の 0、正のゼロ、空バイト列で埋める。NULL を含む一致判定、列統計、辞書マスクは元の論理値から作る。run 長は実際に符号化する列で数え、PDE の distinct 率・例外率は非 NULL の分母で数える。全 NULL は既存表現へ送る。子ストリームには SQL の NULL がない。
2. N ≤ 640 なら全数で試す。大きいブロックでは `k = min(10, max(2, ceil(N / 6400)))` 個の等長に近い区間を作り、各区間で連続64値を取る。短いブロックでも前半と後半の両方から取るために下限を2とした。32,768行では6×64、64,000行の比較用ハーネスでは10×64。区間 i の範囲は `[floor(iN/k), floor((i+1)N/k))`。seed は固定実験 seed・ブロック通番・列番号・子の経路から決める。各候補に同じサンプルを渡す。試走の RLE には区間境界を渡し、離れた区間の両端を1本の run として数えない。辞書の一意値と FSST の学習データは全区間を共有する。
3. 固定費（ヘッダー、辞書表、シンボル表）と可変費（符号、run、例外）を分けて見積もる。試走は本番と同じエンコーダーで候補の子まで符号化し、サンプルの中で再サンプリングしない。たとえば辞書は全体の一意数・一意文字列バイト数を取得できればそれを使い、行の code ストリームだけを件数比で外挿する。他の候補は固定費＋試走の可変バイト×N/試走件数を初期推定にする。辞書統計のためのメモリが取れなければ一意数を下限として扱い、正確値が必要な候補をスキップする。
4. 推定最小の根を本体に適用し、生成した **実際の子列で再度選択**する。残り深さを根3→子2→孫1→Raw 0と減らす。One Value と Raw は終端。全数を見て One Value が崩れた、サンプルより例外が多い、符号幅が足りない場合は候補を棄却する。推定の失敗はデータを書けない理由にならない。
5. 初期実験では有効な従来 TLCS 表現を必ず1個保持する。新候補と従来候補を**同じ開始オフセットから書いた実バイト**（データ、aux、アライメント、エンベロープ、CRC）で比較し、同値なら従来候補を採る。既存 narrow 辞書の成功ブロックは初版ではそのまま確定する。従来の直接集計・辞書フィルターを使う価値は、後述のクエリ A/B で別途測る。深さ制限に加え、1列に使うサンプル候補の試走回数を初期値64で制限し、超えた枝は Raw の見積もりにする。

```text
choose(stream, depth, budget):
    if depth == 0 or stream is empty: return Raw(stream)
    profile = summarize(stream, budget)
    sample = stratified_runs(stream)
    candidates = viable_schemes(stream.type, profile, depth)
    root = lowest_estimated_bytes(candidates + Raw, sample, profile, budget)
    parts = split_full_input(root, stream, budget)
    if parts declined: return Raw(stream)
    children = [choose(part, depth - 1, budget.remaining) for each typed child]
    return smaller_of(Raw(stream), validated_node(root, parts, children))
```

`Raw` の費用は長さから計算できる。比較のためだけに平文をもう一度割り当てる必要はない。型付きの `NotBeneficial` とエラーの `Status` を分ける。書き込み候補の予算不足は従来方式へ戻せるが、読み取り時に破損したペイロードを平文と解釈するフォールバックは設けない。

## 4. Pseudodecimal のビット契約

§4、Listing 2 の PDE は、同じブロックの行ごとに異なる指数を使える。既存 PAX の ALP とは別候補にする。`F[e]` は `10^-e` を最近接偶数丸めした binary64 の表（e=0…22）。書き手と読み手で同一の23個の `uint64_t` 定数からロードし、実行時の `pow` や段階的な除算で生成しない。例えば `F[2]` は `0x3f847ae147ae147b`。丸めは IEEE 最近接偶数の通常環境で実行し、fast-math、FTZ/DAZ 等のモードで契約を満たせない実装はそのモードを解決するまでこの形式の読み書きを有効にしない。

| ストリーム | 長さ | 内容 |
|---|---:|---|
| exp | N | 0…22 は成功、23 は patch。24以上は破損 |
| digits | N − patch_count | 成功行順の符号付き int32。内部整数葉に渡す際は符号拡張 |
| patches | patch_count | 失敗行順の binary64 の生ビット。NaN payload と符号も保存 |

**encode**。入力は最初から `uint64_t` のビット列として保持する。指数ビットが全1の値と負ゼロは演算前に patch。ほかは e を昇順に試し、`round(abs(x)/F[e])` の絶対値に元の符号を適用する。非有限の商や int32 の範囲外を **整数へのキャスト前に** 除外する。候補 d に対し `bits(double(d) * F[e]) == input_bits` のときだけ成功とし、最初の成功で終了する。Listing 2 は絶対値を使う簡略表記なので、負の digits は本文と §4.2 の例に従って復元する。非 NULL の例外が50%を超えるか、一意値が10%未満なら PDE を候補から外す（§4.2）。

**decode**。指数を行順に走査し、23のときだけ patches、ほかは digits から1個消費する。最後に3列の消費件数を検査する。例として `[0.99,3.25,-6.425,5.5e-42,-0.0]` は `exp=[2,2,3,23,23]`、`digits=[99,325,-6425]`、patches は末尾2行の元ビット。0.99 の復元ビットは `0x3fefae147ae147ae`。SQL の `=` では負ゼロの喪失を検出できないので、試験は `bit_cast<uint64_t>` 同士で比較する。

## 5. TLCS 内の表現と読み取り

**書式案**。既存の `TlcsColumnEncoding` とは独立の内部タグを持つ。新しい外側タグを1個（仮称 `kBtrCascade`）割り当て、`ColumnMeta.data` が下記の単一スパンを指す。外側の nulls は現行通り、aux は空。既存の `kNarrowDict` 以外にその code mask、code min/max、const-code フラグを立てない。値域、NaN の有無、符号の属性は元の列から計算したものを引き継ぐ。整数の初版は符号付き INT64 と DATE。unsigned の fast path は現行形式へ委譲する。

```text
envelope    = node(root) | crc32c_le32(all bytes of root node)
node        = scheme:u8 | type:u8 | children:u8 | reserved_zero:u8
              | logical_count:u32le | local_bytes:u32le | subtree_bytes:u32le
              | local[local_bytes] | child_node[0] ... child_node[children-1]
```

`subtree_bytes` は16バイトのヘッダーから最後の子の末尾まで。順序は以下で固定し、オフセットは子ヘッダーの長さから求める。子には独立した外側 CRC を付けない。木の整数は LE、文字列は長さ付きの任意バイト、DOUBLE は IEEE ビット。型タグは I64、U32、F64bits、Bytes の列を区別し、行数・長さ・code は U32。確定タグ値は reader を入れる変更で列挙・予約し golden bytes に固定する。 新タグでは `for_width=0` とする。One Value、RLE、辞書、Frequency の DOUBLE の同一性比較はすべてビット単位。順序による同率の恣意性をなくすため、最頻値が複数なら最初に現れたものを採る。

| ノード | local と子の順序（提案） |
|---|---|
| Raw / One Value | 子なし。固定幅は型の幅で N 個 / 1個。Bytes は各要素を `u32le len + len bytes` で格納。空列の標準形は N=0 の Raw |
| RLE | local なし。子0は同型の run 値、子1は U32 run 長。それぞれ R 個 |
| Dict | local なし。子0は D 個の同型辞書値、子1は N 個の U32 code。初版は初出順を採用。F64 はビット等値、文字列はバイト等値で一意化する |
| Frequency | local に最頻値1個（Raw の1要素表現）と N ビットの例外マスク。行 i は byte `i/8` の下位から `i%8` 番目、1が例外、末尾の未使用ビットは0。子0は popcount 個の同型例外 |
| PDE | local なし。子0は U32 exp、子1は I64 digits（値域 int32）、子2は F64bits の Raw patches。例外の位置は exp から一意に決まる。SIMD 用マスクは復号時に生成可能 |
| 整数パック | 最初の葉は既存の TLCS ビットパック FOR を再利用し、必要な base を local に LE64 で置く。内部 U32 は範囲を検査してから扱う。BP128/PFOR を追加する変更には、PAX の小ブロック境界を越える分割方法・例外表・端数ブロック・端数ビットの golden を含める |
| FSST | Bytes 専用。子0に各文字列の展開後長 U32。local にシンボル数 u8、各シンボルの長さ u8 と1…8バイト、続いて符号列。符号255は直後の1バイトをリテラルにする。Dict の辞書値側にこのノードを置くと Dict + FSST。空文字と NUL を含む文字列を扱える |

初版は NULL に既存の compact nullmap、Frequency に dense bitmap を使う。論文の Roaring は、例外が疎なブロックで bitmap サイズと展開時間を測った後の候補とする。実装時は bitmap の形式識別子を追加し、位置の単調性・件数・範囲を検証する。既存 bitmap の意味を変更しない。

**reader の契約**。外側の型と根の型・行数、DirGroup の範囲、CRC、ノードの親子型・個数、深さ、各部分長の checked 加算、木が末尾と一致することを検証してから結果を公開する。RLE は長さ総和、Dict は code < D、PDE は行種別ごとの消費数、FSST は展開後長の総和と入力の完全消費を検証する。ヘッダーが宣言する長さで無条件にメモリを取らない。スキーマや親の制約とブロック予算の両方で展開量を上限づける。FSST の lengths-only でバイト列の割当を省く場合も、未検証ブロックでは符号の有効性と実際の展開長を確認する。破損は `kCorrupt`、正当なデータで予約不能ならメモリ制限の Status を返す。

次の経路を同じ検証済みデコーダーに接続する。1本だけ対応すると、全走査は正しくても stub の hydration や再コンパクションで異なる行を作る。

- `ParseDirGroupBody` の既知タグ上限チェック、`ColumnPayloadSpansValid`（`LoadDirGroupFromFd` から呼ばれる encoding 別スイッチで `default` は `false` を返すストリーム範囲検証ゲート）、`Open` / `OpenWithStoredSchema` のバージョン検証。
- `DecodeBlockColumnsWithOptions` の paged / mmap の両方、`PlanColumnDecode` と `DecodeSingleColumnBlockForCache` の resident 化、`DecodeColumnBlockFromFile`（`BuildResidentStoreInternal` および `BuildColumnCacheEntries` から呼ばれる常駐ストア／列キャッシュ用の読み口。未対応の encoding タグを素通りさせて未初期化バッファや生バイトとして扱わないよう明示的に検証・拒否する）、`DecodeSingleRowByBlockIndex` からの点読み。初版の点読みは1列ブロックの検証付き展開で正しさを確保する。
- `TryGatherMmapFixedColumns` は対応していない木を通常デコードに返す。VARCHAR の `varchar_rows` は既存の厳密昇順 ordinals、lengths-only は末尾オフセットの契約を保つ。ローカル辞書を返す最適化を入れるまでは `dict_encoded=false` とし、通常の bytes + ends を埋める。[各読み口](../table/tlcs_file.hpp)
- 必要なバッファは列・呼出し元ごとの scratch に持ち、ピークは子列、出力、保持中の従来候補も含めて計上する。選択中の候補を全件保持しない。キャッシュに残す辞書と展開済みデータは既存の columnar pool に計上し、reclaim 中の既存のロック順を守る。[メモリ管理](../common/memory_budget.hpp)・[ロック順](lock_order.md)

**書式切替**。現行の `TLCS0001` はヘッダーの整数 version=3 が有効値。提案の新タグをファイルに出す段階で TLCS を次バージョン（現在基準で4）に上げる。ADR 0011 に従い、旧版を明示エラーで拒否し、比較用 DB は同じソースから再ロードする。A/B の両群は同じ新ヘッダーで作り、off では従来のコーデック集合を使う。仮ファイル破棄、stub 確定、rename 失敗時の回復、WAL の永続化順序は既存のコンパクション経路に任せる。たとえば既存ページ数に stub が収まる経路では、確定済みファイルの rename が成功してからページチェーンを置換する。この順序を新しい writer の中へ移さない。対応する書式変更で `page_format.md` と `wal_format.md` の記述を同期する。[ADR 0011](adr/0011-no-on-disk-compatibility.md)・[現行書式](page_format.md)・[公開処理](../database/database.cpp)

## 6. 展開とクエリ実行

スカラー版を参照実装にする。最初は `Decode(node, destination, scratch)` を子から親へ評価する。RLE は値と長さを展開して繰り返し、辞書は code を値へ変換、Frequency は最頻値を埋めて例外を戻す。スカラーと比較して有益な組み合わせだけ特化する（論文 §5、Listing 3）。

| 特化 | 実装内容 | 決して変えてはいけない観測 |
|---|---|---|
| RLE の一括展開 | 同一値をベクトル単位で埋める。端数はマスクまたはスカラーで処理。論文の余分な32バイトへの書き込みはパディング所有が保証された専用 scratch に限る | 呼出し元が渡した span の末尾や次の列の先頭を上書きしない |
| Dict と RLE の融合 | Dict の code 側が RLE なら、run ごとに1回だけ辞書を引き、値を run 長だけ出力する。論文は平均 run 長 > 3 を融合条件にした。固定幅は dispatch 後に gather も比較する | run ごとの NULL、重複数、順序を保持。DOUBLE の生ビットも一致 |
| 文字列の一括展開 | FSST の符号列を連続して展開し、非圧縮長の前置和で境界を戻す。辞書文字列を借用できる将来の API では `(offset,length)` と辞書所有者を同じ寿命にする。lengths-only は長さの子で回答できる | バイナリの NUL・空文字・NULL、選択行の末尾オフセット、照合順序。memcmp で SQL の照合を置き換えない |
| PDE のベクトル展開 | 4レーンごとに exp=23 のマスクを検査する。全レーン成功時は i32→f64 変換と `F[e]` の乗算、例外を含む組だけスカラー。scalar と SIMD を強制選択できる単体テストを作る | 特殊値・負ゼロ・丸め結果のビット完全一致。最後の1〜3行を余計に読まない |

局所辞書で述語を評価する拡張では、まず辞書値ごとに**既存の型・照合順序で**述語を評価し、そのブロック内だけで code→判定表を使う。初出順 code の大小には SQL の順序の意味がない。NULL 位置は SQL の三値論理に戻す。MVCC の古いスナップショットに対する stub の直接読み、実行時フィルター、zone map のスキップ条件は既存の適格性判定に従う。[全走査の可視性](../table/full_scan_iterator.cpp)・[ブロック述語](../executor/detail/columnar_tlcs_predicates.cpp)

## 7. 実装順と完了判定

| 変更単位 | 成果物 | 次へ進める条件 |
|---|---|---|
| 1. オフラインの選択器 | `table/` 内に型付きストリーム、連続区間サンプラー、統計、scalar の Raw / One / RLE / Dict / FOR。既存の PAX コーデックを参照し、TLCS のバイトをまだ出力しない | 木の往復、深さ0・1・3の終了、同じ入力・seed の決定性、子列が元の行数より短い場合のテストが通る。全候補を全数で試すオラクルと選択理由を比較できる |
| 2. Pseudodecimal | digits / exp / patches の生成・消費、F64 のビット単位比較、Frequency と整数の子圧縮。PDE 単体と自動選択を別々にテスト | 通常小数・例外・指数境界を含む往復試験。PDE を必ず使う golden と、PDE を見送る分布の試験を分ける |
| 3. ストレージ接続 | 上の envelope と scalar reader を先に揃える。版検査・公開・再起動・点読みまで通った時点で writer の opt-in を導入。フラグ候補は `TINYLAMB_TLCS_BTRBLOCKS=1`。採用時に環境変数一覧に記載する | 強制した全ノードが実ファイルに現れ、mmap / paged、resident / 非resident、stub 再取得、再コンパクションで同一の結果。オプトアウトの対照群とクエリ結果が一致 |
| 4. 文字列と SIMD | FSST 単体・Dict + FSST、lengths-only、融合、CPU ごとの dispatch。整数パックや bitmap の追加は個別に A/B できるようにする | scalar / SIMD の差分、通常射影・選択射影・辞書フィルターを通過。改善した列と退行した列を同じ表で報告 |
| 5. 既定値の判断 | 圧縮率、書き込み時間、スキャン速度、点読み、ピークメモリ、実クエリの計測 | 新形式を選んだ列があり、対象データの実ファイル縮小と正しいクエリ結果を確認。デコードや P95 の退行が測定ノイズを超える分布は選択条件を狭め再測定 |

**最初に書くテスト**。PDE の `+0/-0`、異なる NaN payload、±∞、最小 subnormal、int32 境界、10進で似た値の隣接 ULP。RLE の1行・全行1 run・符号境界をまたぐ run、全 NULL・最頻値が同率・例外先頭末尾、同じバイト列の辞書値が別ブロックで別 code になるケース。文字列は空、埋め込み NUL、255相当のリテラル、長い一意値、高重複。行数は 0（ヘルパー）、1、63/64/65、127/128/129、32,767/32,768、末尾が1行の2ブロックを含める。破損系は長さ不一致・親子型違い・過深木・範囲外 code・patch 不足・CRC 不一致・過大な展開申告を、公開 API の Status と予算解放まで検査する。

既存の受け皿は `tlcs_compression_test` と `tlcs_file_test`。後者の `ForcedPagedModeCheckpointReopenAndMvccMutations`、`SingleRowPointReadMatchesEveryEncodingAndBlockBoundary` などを新方式にも通す。通常の入力では古い方式が勝つことがあるため、書いたファイルの version と encoding、期待した子タグも断言する。コーデックとファイルの fuzz harness に有効な木を seed として渡し、reader 単体とコンパクション後の読み戻しを分けて確認する。[コーデック試験](../table/tlcs_compression_test.cpp)・[実ファイル試験](../table/tlcs_file_test.cpp)・[コーデック fuzzer](../table/fuzz/tlcs_compression_fuzzer.cpp)・[ファイル fuzzer](../table/fuzz/tlcs_file_fuzzer.cpp)

```bash
cmake --build build -j --target tlcs_compression_test tlcs_file_test
ctest --test-dir build --output-on-failure -j"$(nproc)" -R 'Tlcs(Compression|File)Test\.'
python3 scripts/check_layering.py
python3 scripts/check_ooc_invariants.py
```

## 8. 評価で答える問い

1. **選択器は何を取りこぼしたか。** 同じブロック・同じ型付き候補・同じ深さで、実験用にはすべての合法な木を実際に圧縮する。費用の大きいオラクルは固定した列・ブロックの小標本に限定し、探索を打ち切ったブロックを最適値の分母に入れない。サイズ比 `chosen_bytes / oracle_bytes`、2%以内の割合、選択器 CPU 時間、系列をまたぐ分布変化を記録する。論文 §6.3 の77%は Public BI の各列の先頭ブロックにおける「最適または2%以内」の割合で、3.3%は平均の圧縮率損失、1.2%は選択の CPU 比率。同じ尺度で比較し、Tinylamb の期待値には流用しない。
2. **何が何バイト減ったか。** 同じソース・行順・ロード手順・コンパクション条件で、従来選択、新選択のみ、PDE 追加、文字列・融合追加を比較する。列×ブロックごとに型、行数、NULL 率、実際の木、各部分列とヘッダーの bytes、棄却理由、encode/decode 時間を記録する。ファイル全体は `.tlcs` の実バイトと、チェックポイント後の DB 関連ファイル合計を分ける。旧形式で作った DB の使い回しは測定に入れない。
3. **サイズ削減は結果を読む速さに結び付いたか。** メモリ内の復号は `Tu = 展開後バイト / 復号秒` と `Tc = 入力圧縮バイト / 復号秒` の両方を測る。strings は所有バイト列への materialize と辞書参照返却を別測定にする。ローカル I/O の冷・温、全列・少数列・lengths-only、点読み、二回目のキャッシュヒット、load/compaction 時間と peak RSS / columnar charge を記録する。論文 §6.6 の Public BI における Parquet+Zstd 比3.8倍はインメモリ展開、§6.7 表5は S3 上の5ワークブックの比較で、ローカル SQL の速度とはそれぞれ測定対象が違う。
4. **実ワークロードのどの列とクエリが得をしたか。** まず Public BI の MLB_11 を使って文字列と DOUBLE が現れる実際のクエリを測り、TPC-H、ClickBench を対照にする。各クエリで結果の一致、中央値・P95、実行回数、並列度、コード版、CPU とキャッシュ条件を記録する。P95 を出すケースは3反復のデフォルトから回数を増やす。DuckDB / ClickHouse の数字は同じ入力をロードした外部比較、実装採否の対照は同一 Tinylamb の従来選択。ワークロードが TLCS を読んだことを選択・読み取りカウンタとファイルのタグで確かめる。[Public BI 比較ハーネス](../benchmark/comparison/cloud_bi_bench.py)・[ClickBench](../benchmark/comparison/README-clickbench.md)・[TPC-H](../benchmark/comparison/README-tpch.md)

引き継ぎ時に残すものは、最小の golden ブロック、再現に使った seed と実際の木、同じ入力の A/B 結果である。この3点があれば、圧縮率の差がサンプラー、個々の葉、スキャン時の展開、または共有辞書の選択のどこで生じたかを次の実装者が切り分けられる。
