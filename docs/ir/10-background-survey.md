# 10. 先行研究の調査と、取り入れるもの

2026-12-06 の調査。TinylambIR の層構成と、圧縮データの扱い方を決めるための材料。出典は末尾。

## 0. 結論

当初の案「Cascades の物理プラン → 機械的に TinylambIR を生成 → TinylambIR 上で最適化 → LLVM-IR」は大筋で正しい。先行例を踏まえて次の 4 点を加えた。

1. **2 層にする。** 重い最適化をかける宣言的な上位層（High。LingoDB の relalg/subop に相当）と、ほぼ最適化しない平らで速い下位層（Low。Umbra IR に相当）に分ける。
2. **生成しながら畳み込む。** Umbra は命令を追加する時点で定数の畳み込みと重複排除を行い、あとは DCE だけ。LingoDB も遅延を減らすため、正規化・CSE のパス全体をやめて生成時に畳み込む方式（createOrFold）へ移った。
3. **出口を LLVM-IR だけにしない。** Umbra は高速バックエンドと LLVM を、クエリの途中でも切り替える（adaptive execution）。TPC-H SF10 の合計が数秒の世界では、最適化つき LLVM のコンパイル（1 クエリ数十 ms）がそのまま負けになる。
4. **圧縮形式はブロックごとに変わる。** コンパイル時には決まらないので、形ごとに特殊化してブロック単位で振り分けるか、HyPer の Data Blocks のように「圧縮形式ごとのスキャン → JIT 済みパイプライン」に分ける。

MLIR そのものは採用しない。依存が大きく、tinylamb は Linux（LLVM 18）と macOS（LLVM 23）で LLVM の版が揃っていない。自前の小さな IR にして、LLVM の版の違いは Low → LLVM の変換層 1 か所に閉じ込める。

## 1. LingoDB（MLIR ベース、TUM）

### 1.1 層構成（PVLDB 2022）

- 方言: relalg（関係演算子。述語は入れ子のリージョン）、db（decimal・string・date・nullable などの型とスカラー演算）、dsa（ループ、テーブルビルダ、ベクタ、ハッシュ表）、util（pack/unpack、軽量な ref/varlen 型）。下位は MLIR 標準の arith/scf/llvm を再利用。
- 下ろし方: SQL → relalg/db → MLIR のパスでクエリ最適化（簡約、非相関化、選択の押し下げ、DP による結合順序、物理演算子の選択）→ produce/consume で db/dsa へ → NULL 除去パス → arith/scf/util → llvm → LLVM IR を JIT。
- LLVM のパスは instcombine・reassociate・GVN・simplifycfg の 4 本に絞っている。
- ソート・文字列比較・日付演算などは C++ のランタイムに置き、生成コードから呼ぶ。
- TPC-H Q2 で MLIR 側 13 ms、LLVM 側 68 ms。adaptive execution がないので、SF1 のコンパイル時間は HyPer より長い。

取り入れる点:
- 最適化を IR 上の小さく独立したパスとして書く。
- NULL 除去を独立したパスにする（NULL になり得ないと証明できた箇所から nullable を外す）。
- 重い処理は C++ のランタイムに置き、生成コードからは呼ぶだけにする。

### 1.2 Sub-operator（PVLDB 2023）— 最も取り入れる価値がある

- 関係演算子の下に、細粒度で宣言的な演算子の層を置き、「何を計算するか」と「命令的にどう実装するか」を分ける。
- 状態を明示的な型として持つ: table、single、buffer、map、multimap、heap（上位 k 件）、array、resultTable。ビュー: continuousView、sortedView、hashIndexedView、segmentTreeView。
- 演算: scan 系、map/filter/union/rename、状態アクセス（materialize、insert、lookup、lookupOrInsert）、参照アクセス（gather、scatter、reduce）、制御（generate、nestedMap、loop）。
- 例: LEFT OUTER JOIN = 小さい側を multimap に insert → 他方で lookup → nestedMap で一致を scatter で印付け → union で一致しなかった行を NULL で埋める。
- 自動最適化:
  - **並列化**: 状態への読み書きの衝突を解析して、スレッドローカルに分割する／アトミックにする／エントリにロックを付ける、を自動で選ぶ。
  - DeferLoading（必要になるまで列を読まない＝遅延実体化。TPC-DS の一部で最大約 3 倍）、EntryCompression（最大約 25%）など。
- 集約・ソートの実装量は DuckDB の約 1/4。
- **タプル単位の data-centric 生成で、SIMD ベクタ化はしていない**（今後の課題とされている）。

取り入れる点:
- パイプラインの層の中心を「明示的な状態＋状態アクセス演算」にする。ハッシュ集約・JOIN・TopN・窓関数を状態の組み合わせとして書く。
- 並列化と Out-of-Core（スピル）を「状態への操作の解析」として自動で入れる。メモリ予算の管理（`ChunkedCharge` など）も状態型の属性にできる。
- DeferLoading は TLCS の遅延実体化そのもの。

### 1.3 コンパイル遅延の削減（ADMS 2026、LingoDB + TPDE）

- LLVM を通さず、MLIR の下位方言から直接 TPDE で機械語を出すバックエンドを作った。演算の意味は C のスニペットで書き、ターゲット依存の部分は x86-64 と AArch64 だけ。約 3.1k 行（Umbra のバックエンドは推定 13.3k 行）。
- コード生成は最適化つき LLVM より最大 66 倍、O0 より約 20 倍速い（TPC-H SF1 で約 0.29 ms 対 19.28 ms / 6.45 ms）。実行速度は O0 と最適化つきの間で、SF10 では LLVM より最大 26% 遅い。
- MLIR 自体の重さ対策: 本番では検証を切る、高価な正規化パターンを切る、生成時に畳み込む、そもそも余計な IR（box/unbox）を出さない。
- データのチャンクに対するベクタ化フィルタを導入している。

取り入れる点:
- 「余計な IR を出さない・出しながら畳む」を最初から設計に入れる。
- 将来の高速バックエンドの候補として TPDE を入れる（x86-64 と AArch64 の両方があるので macOS arm64 にも効く）。

## 2. Umbra（自前 IR、TUM）

### 2.1 Tidy Tuples（コード生成器）

- 物理プランを 1 パスでたどり、produce/consume で Umbra IR を直接出す。
- 5 層: 演算子トランスレータ → データ構造（ハッシュ表など）→ タプル（pack/unpack/hash）→ SQL 値 → Codegen API。
- Codegen API は静的型付きで、If・Loop・Function の構文が SSA を直接出し、PHI を自動で作る。
- **SQLValue**: NULL フラグ・値・SQL 型の組。NULL の伝播、オーバーフロー検査、暗黙キャストを 1 か所に集める。
- **Proxy**: 生成コードから既存の C++（ハッシュ表への挿入など）を呼べる仕組み。inline 指定の関数は最適化バックエンドでだけ展開する。

取り入れる点:
- 物理プラン → TinylambIR の生成器は Tidy Tuples の 5 層を真似る。特に SQLValue 相当と、型付きの C++ ビルダ API（PHI 自動生成）。
- Proxy 方式で、既存の C++ 実装（TLCS のデコーダ、ハッシュ表、文字列関数）をそのまま呼べるようにする。全部を IR で書き直さない。

### 2.2 Umbra IR（平らな下位 IR）

- LLVM IR に似せたが、柔軟性を捨てて速さを取った。大がかりな変形には向かない。
- 命令・基本ブロック・関数を連続した動的配列に置く。命令は可変長で、先頭にオペコードと型を持ち、4 バイトのオフセットで参照する。
- 命令の追加時に定数の畳み込みと重複排除。あとは別パスの DCE だけ。
- DB 向けの命令: 溢れたら分岐する検査付き算術、NULL 定数を使わない isNull、CRC・rotate、128 ビット型、load/store に組み込んだアドレス計算。

取り入れる点:
- TinylambIR-Low は「密な配列＋オフセット参照＋追加時の畳み込み」にする。
- **検査付き算術とエラー出口を IR の第一級機能にする。** tinylamb は例外を使わないので、オーバーフローやゼロ除算は「Status を返して関数を抜ける分岐」として表す。
- ハッシュ用に CRC 命令を持たせる（x86 SSE4.2 と ARMv8 の CRC32 の両方にある）。

### 2.3 バックエンドと adaptive execution

- Flying Start: Umbra IR から x86 を 1 パスで出す。最適化つき LLVM と比べてコンパイルは約 108 倍速く、実行は約 1.2 倍遅い（TPC-H SF1）。2000 結合のクエリでは LLVM 約 150 秒に対して 0.04 秒未満。
- adaptive execution: 既定は Flying Start で始め、長く走るクエリは途中で LLVM 版に切り替える（HyPer はバイトコードインタプリタ → LLVM O0 → 最適化 LLVM）。HyPer でも LLVM による TPC-H のコンパイルは 1 クエリ 40〜90 ms かかっていた。
- ARM 版（FireARM）: Umbra IR が x86-64 前提で作られていたため、メモリ順序（AArch64 は acquire/release 専用の命令が必要）、8/16 ビット演算の効率、乗算加算命令の検出、即値の扱いなどが後から問題になった。

取り入れる点:
- 最初から複数バックエンドを前提に Low を作る。第 1 段は LLVM（既存の ORC JIT を流用）、第 2 段で高速側を足し、morsel 単位で切り替える。
- Low の設計段階で x86-64 と AArch64 の両方を意識する（アトミックのメモリ順序を命令の属性として持つ、狭い整数演算を避けるなど）。

## 3. 圧縮実行と SIMD（LingoDB と Umbra がやっていないこと）

- **Data Blocks（HyPer、SIGMOD 2016）**: 固定サイズのチャンクごとに軽量圧縮（順序付き辞書、切り詰め、単一値）した列ブロック。min/max に加えて Positional SMA で走査範囲を狭める。圧縮形式がブロックごとに変わるので、**圧縮形式ごとに特殊化したベクタ化スキャン（解釈実行）が一致行を取り出し、それを JIT 済みパイプラインが消費する**。TLCS ＋ゾーンマップの構成にほぼそのまま当てはまる。
- **Relaxed Operator Fusion（PVLDB 2017）**: 融合したパイプラインの途中に「ステージング点」を置いて一時的に実体化し、その区間で SIMD とソフトウェアプリフェッチを効かせる。push 型の JIT と SIMD を両立させる定番の手法。
- **White-box Compression（CIDR 2020）**: 論理列を、保存された物理列に対する公開された関数として表し、ブロックのヘッダにその対応を書く。関数が公開されているので、DB は最適化と実行の両方でそれを使え、述語の押し下げなどがしやすくなる。ブロックごとに関数が違う場合にどうエンジンへ組み込むかは、研究課題として残っている。

取り入れる点:
- High に「ステージング点（選択つきの小バッファ）」を明示的に置けるようにし、融合する区間とベクタ化する区間を最適化パスが決める。
- 圧縮形式を「中身の見えないバイナリ」ではなく「部品の木」（ホワイトボックス）として持ち、部品ごとの書き換え規則で述語と集約を押し込む（[20](20-codec-primitives.md)）。
- 形（部品の木の構造）のハッシュで JIT の結果を共有し、表に現れる形だけを特殊化する。まれな形は展開経路で処理する。

## 4. 自己デコードするファイル形式（F3、AnyBlox、Vortex）

ファイルに WASM のデコーダを同梱して、未知の圧縮方式でも読めるようにする案の検討。

- **F3**（CMU・清華大ほか、SIGMOD 2026）: ファイルにデータ・メタデータと、デコード用の WASM バイナリを含める。WASM は、読み手がネイティブのデコーダを持っていないときの代替経路で、目的は前方互換。ネイティブ比の減速は 10〜30% 程度と主張している。
- **AnyBlox**（TUM、VLDB 2025）: 同じ発想をより詰めたもの。
  - デコーダの関数は `decode_batch` の 1 つで、列の射影はビットマスクで指定でき、出力は Arrow の Record Batch。**行の絞り込み（述語の押し下げ）の API はない**。
  - WASM の SIMD は 128 ビットまで。ネイティブの SSE2 は WASM の V128 より約 40% 速く、AVX2・AVX-512 はさらに速い。FSST は 8 バイトの読み出しを 4 バイト 2 回で真似るため WASM 版が 43% 以上遅い。
  - DuckDB 上の TPC-H（32 スレッド）で、ネイティブ表 978 MT/s、AnyBlox 経由の Vortex 593 MT/s、Parquet 396 MT/s。
- **Vortex**: エンコーディングを差し替え可能にし、カスケード圧縮（BtrBlocks 型）と、圧縮したまま動く計算カーネル（compute function）を持つ。

判断:
- 「展開して返す」という契約のままでは、Parquet より速くなっても DuckDB のネイティブ表には届かない。壁は 3 つある。展開してから処理するので圧縮したまま計算できない、サンドボックスの境界で融合やインライン展開ができない、SIMD が 128 ビットに制限される。
- そこで、コーデックとの契約を 3 段にする（[20 §4](20-codec-primitives.md)）。L0 = 展開（WASM でもよい、互換性の床）、L1 = 圧縮したままの絞り込みと集約のカーネル、L2 = 部品の木（ホワイトボックス）として JIT が融合する。エンジンは理解できるいちばん上の段を使う。
- tinylamb は単体の RDBMS なので、互換性が要るのは主に「自分の古い版・新しい版」と「primary-s3 の別ノード」の間。ファイルに入れるべきは WASM よりも部品の木（L2 の定義）で、WASM が要るなら同じ定義から生成すればよい。TinylambIR の `Opaque` 葉（[40](40-high-spec-v0.1.md)）が L0 の受け皿になる。

## 出典

- Jungmair, Kohn, Giceva. Designing an Open Framework for Query Optimization and Compilation. PVLDB 15(11), 2022. https://www.vldb.org/pvldb/vol15/p2389-jungmair.pdf
- Jungmair, Giceva. Declarative Sub-Operators for Universal Data Processing. PVLDB 16(11), 2023. https://www.vldb.org/pvldb/vol16/p3461-jungmair.pdf
- Ladner, Döllerer, Engelke, Jungmair. Maintainable, Low-Latency and High-Quality Query Compilation with MLIR and TPDE. ADMS 2026. https://www.vldb.org/2026/Workshops/VLDB-Workshops-2026/ADMS/ADMS26_2.pdf
- Kersten, Leis, Neumann. Tidy Tuples and Flying Start: Fast Compilation and Fast Execution of Relational Queries in Umbra. VLDB Journal 2021. https://db.cit.tum.de/people/sites/kersten/Tidy%20Tuples%20and%20Flying%20Start%20Fast%20Compilation%20and%20Fast%20Execution%20of%20Relational%20Queries%20in%20Umbra.pdf
- Gruber et al. Bringing Compiling Databases to RISC Architectures. PVLDB 16(6), 2023. https://db.cit.tum.de/~gruber/p791-gruber.pdf
- Neumann. Evolution of a Compiling Query Engine. PVLDB 14, 2021. https://www.vldb.org/pvldb/vol14/p3207-neumann.pdf
- TPDE: A Fast Adaptable Compiler Back-End Framework. https://arxiv.org/pdf/2505.22610
- Lang et al. Data Blocks: Hybrid OLTP and OLAP on Compressed Storage using both Vectorization and Compilation. SIGMOD 2016.
- Menon, Mowry, Pavlo. Relaxed Operator Fusion for In-Memory Databases. PVLDB 11, 2017. https://www.pdl.cmu.edu/PDL-FTP/Database/p1-menon.pdf
- Ghiță, Tomé, Boncz. White-box Compression: Learning and Exploiting Compact Table Representations. CIDR 2020. https://ir.cwi.nl/pub/29515/29515.pdf
- Zeng et al. F3: The Open-Source Data File Format for the Future. SIGMOD 2026. https://github.com/future-file-format/f3
- Gienieczko, Kuschewski, Neumann, Leis, Giceva. AnyBlox: A Framework for Self-Decoding Datasets. PVLDB 18(11), 2025. https://www.vldb.org/pvldb/vol18/p4017-gienieczko.pdf
- Vortex. https://github.com/vortex-data/vortex
