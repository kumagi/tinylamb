/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_SQL_ORACLE_FUZZER_HPP
#define TINYLAMB_SQL_ORACLE_FUZZER_HPP

#include <cstddef>
#include <cstdint>
#include <random>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

namespace tinylamb {

// Metamorphic- and constraint-oracle fuzzing of the SQL engine (Cascades
// optimizer and executor logic bugs), following arXiv:2311.06728 taxonomy:
//
// - TLP (Query Partitioning): Q == Q[p AND c] U Q[p AND NOT c] U Q[p AND
//   c IS NULL].  Q is a single-table projection over the generated base table
//   (columns, *, COALESCE, arithmetic, or CASE) and c is a generated
//   predicate (DISTINCT and join shapes are covered by other oracles below).
// - Aggregate TLP: grouped COUNT(*)/SUM over Q[p] must equal the three
//   partitions merged group-wise.
// - UNION ALL partitioning: the same split, but recombined by the engine's
//   set-operation executor instead of the harness (covers UNION ALL bags,
//   row ordering and spill paths).
// - Subquery differential: COUNT over t matching j spelled three ways
//   (IN subquery / correlated EXISTS / JOIN+DISTINCT semi-join) must agree;
//   exercises decorrelation, apply and hash-join against each other.
// - Set-operation mirror: UNION/INTERSECT/EXCEPT in ALL/DISTINCT forms over
//   two generated tables must equal the C++ mirror's multiset semantics
//   (NULL treated as equal to NULL, per SQL set-op rules).
// - Ordered oracle: ORDER BY (ASC/DESC, explicit NULLS FIRST/LAST) with
//   LIMIT/OFFSET must produce the mirror-sorted sequence sliced the same
//   way (verifies row order, sort, and TopN alongside the ordinal-order
//   oracle `ordinal_order`, which checks ORDER BY select-list ordinals with
//   DESC, NULLS FIRST/LAST, and LIMIT/OFFSET).
// - HAVING oracle: grouped COUNT/SUM/MIN/MAX filtered by a mirrored HAVING
//   clause must match the groups surviving in the mirror.
// - CTE oracle: a WITH query filtered inside and outside must equal the
//   equivalent flat query; WITH RECURSIVE counters must match arithmetic.
// - UNNEST oracle: array-literal/GENERATE_ARRAY unnesting (with and without
//   WITH OFFSET, and as a cross join) must match the mirror's element list.
// - NoREC (Non-Optimizing Reference Engine, Rigger & Su, ESEC/FSE 2020):
//   a WHERE predicate the optimizer will rewrite (index range, join
//   selection, IN/BETWEEN/LIKE canonicalization, filter pushdown, GROUP BY)
//   must count the same rows as the same predicate evaluated per row with
//   no WHERE.  `norec` holds scalar pairs (optimized query, reference
//   query).  `norec_content` holds projection pairs whose reference's last
//   column is a 0/1 indicator; indicator-1 rows must match the optimized
//   multiset (paper §3.3).  Replay runs every pair twice: once before any
//   index, and again after the trace's indexes and ANALYZE, so a bad
//   access path disagrees with the unoptimized projection.
// - Constraint-solving / PQS-flavoured oracle: the harness mirrors every
//   generated row in C++ and evaluates predicates with 3-valued logic, so it
//   knows the ground truth; a pivot row is forced into a query via predicate
//   adjustment (p / NOT p / p IS NULL) and must appear in the result.
// - Constraint-rewriting oracle (index independence): results must not
//   change across CREATE INDEX.
// - Statement-type transformation (DQE): COUNT(*) WHERE p must equal the
//   rows affected by DELETE WHERE p, and the remainder must add up.
// - Transaction-splitting oracle: a transaction executed atomically must
//   leave the same state as its statements executed autocommit.
// - AMOEBA-flavoured equivalence oracle (RunAmoebaIteration, opt-in):
//   equivalent predicates are executed and their result rows are compared
//   for semantic equivalence; wall-clock timing is not reported because host
//   scheduling makes timing findings flaky.
// - QPG-flavoured plan feedback: OracleSession rewards generator flavours
//   that surface unseen EXPLAIN plan shapes.
//
// On a failure the fuzzer emits a self-contained `.test` file (see
// SerializeOracleTest); committed `.test` files replay as permanent
// regression guards via ParseOracleTest + ReplayOracleTrace.

// The reproduction recipe for one iteration.  Fields stay empty when the
// corresponding oracle was skipped (e.g. the engine rejected the syntax).
struct OracleTrace {
  std::string table;               // generated table name (unique per run)
  std::vector<std::string> setup;  // CREATE TABLE + INSERTs, in order
  std::string predicate;
  std::vector<std::string> tlp;    // original, part1, part2, part3
  std::vector<std::string> norec;  // scalar pairs: optimized, reference
  // Projection pairs.  The reference query's last column is 1 on rows the
  // WHERE would keep; those payloads must equal the optimized multiset.
  std::vector<std::string> norec_content;
  // PQS: ground-truth row count, pivot id, and the queries that verify them.
  std::string pqs_count;  // SELECT COUNT(*) WHERE p'
  std::string pqs_u;      // SELECT u WHERE p'
  int64_t pqs_expected{0};
  int64_t pqs_pivot_u{0};
  // Aggregate TLP: grouped COUNT/SUM over the full predicate must equal the
  // per-partition results merged group-wise.
  std::vector<std::string> tlp_agg;  // original, part1, part2, part3
  // UNION ALL partitioning: Q[p] as a bag must equal the three partitions
  // combined through the set-operation executor (not a harness-side merge).
  std::vector<std::string> unionall;  // original, 3-way UNION ALL
  std::vector<std::string> or_partition;
  // Subquery differential: three spellings of "t rows matching j" (IN
  // subquery / correlated EXISTS / semi-join via JOIN+DISTINCT) must agree.
  std::vector<std::string> subq;  // exactly 3 when active
  // Scalar-subquery vs LEFT JOIN + COUNT: correlated scalar aggregates must
  // equal the decorrelated join spelling (apply executor boundary).
  std::vector<std::string> ssub;  // exactly 2 when active
  // CASE WHEN vs UNION ALL partition: the ELSE arm must fire exactly on
  // FALSE-or-NULL, i.e. `<p> IS NOT TRUE` (NOT `<p> IS TRUE` would drop NULL).
  std::vector<std::string> cqp;  // exactly 2 when active

  // DISTINCT vs GROUP BY dedup differential: exactly 2 when active
  std::vector<std::string> ddg;
  // PIVOT vs manual CASE-pivot differential: exactly 2 when active
  std::vector<std::string> piv;
  // LIMIT/OFFSET vs ROW_NUMBER window differential: exactly 2 when active
  std::vector<std::string> lwn;
  // NOT IN literal list vs NOT(OR-equals) 3VL differential: 2 when active
  std::vector<std::string> niv;
  // UNION/INTERSECT precedence differential: exactly 2 when active
  std::vector<std::string> usp;
  // QUALIFY vs derived-table WHERE differential: a window predicate above
  // the projection must equal the explicit derived spelling (alias or
  // inline window expression in QUALIFY): exactly 2 when active.
  std::vector<std::string> qualify;
  // Set-op derived table + outer WHERE: pushing the filter into every
  // branch is an identity for all six set operations, so the
  // derived+outer-WHERE and per-branch-WHERE spellings must agree
  // (Bug-36 class: head-only injection silently unfilters UNION tails).
  std::vector<std::string> dso;  // exactly 2 when active
  // NOT IN anti-join with NULL-sensitivity: expected rows carry the
  // three-valued result (empty whenever the subquery holds any NULL).
  std::vector<std::string> notin;  // exactly 1 when active
  std::vector<std::string> notin_expect;
  // Constraint rewriting: probe before/after the DDL must agree.
  std::vector<std::string> index_ddl;
  std::string index_probe;
  // Skip-scan distinct: COUNT(DISTINCT c) / SELECT DISTINCT c must return the
  // same result with and without an index on c (the indexed plan may use the
  // skip-scan-distinct executor).
  std::vector<std::string> skip_probes;
  // Window functions (added 2026-09): "KIND|P1|P2|ARG|PART|FLAGS|DEF|SQL"
  // specs.  Model kinds are recomputed harness-side from the INSERTs in
  // `setup`; every kind additionally runs under physical-row-order
  // permutation and with/without indexes (results must be identical because
  // each probe orders by the unique key).
  std::vector<std::string> window_probes;
  // TOP-n WITH TIES: ORDER BY a LIMIT n WITH TIES must yield exactly the
  // rows whose key is not past the n-th boundary (null-safe, ASC NULLS
  // FIRST).  Compared as a set of u values.
  std::string topties;
  int64_t topties_limit{0};
  // Statement-type transformation: COUNT WHERE p, COUNT all, DELETE WHERE p.
  std::vector<std::string> dqe;  // exactly 3 when active
  // Transaction splitting: statements run inside one txn vs autocommit.
  std::vector<std::string> troc;  // mutating statements
  std::string troc_probe;         // state probe, run in both branches
  // Mirror-checked feature oracles: each stores the query (size 1) plus the
  // expected rows in Row::ToString() form ("[v, v]").  `ordered` sections
  // compare the sequence verbatim; the rest compare sorted multisets.
  std::vector<std::string> setop;           // set-operation query
  std::vector<std::string> setop_expect;    // sorted multiset
  std::vector<std::string> orderby;         // ORDER BY/LIMIT/OFFSET query
  std::vector<std::string> orderby_expect;  // ordered sequence
  std::vector<std::string> ordinal_order;
  std::vector<std::string> ordinal_order_expect;
  std::vector<std::string> ties;           // FETCH FIRST n ROWS WITH TIES
  std::vector<std::string> ties_expect;    // sorted multiset
  std::vector<std::string> having;         // GROUP BY ... HAVING query
  std::vector<std::string> having_expect;  // sorted multiset
  std::vector<std::string> cte;            // {WITH form, inline form}
  std::string recursive;                   // WITH RECURSIVE query
  std::string recursive_expect;            // expected single row
  std::vector<std::string> unnest;         // UNNEST query
  std::vector<std::string> unnest_expect;  // ordered or multiset
  bool unnest_ordered{false};              // WITH OFFSET: compare verbatim
  // Cross-mode / cross-engine differential probes: composite queries (multi-way
  // JOIN + GROUP BY / ROLLUP / GROUPING SETS + HAVING, sibling derived
  // aggregate fusion, shared-CTE restriction pushdown, Window + QUALIFY,
  // correlated subqueries, band joins) compared across unindexed relational
  // AST fallback, default Cascades/Stage JIT, Cascades grouped route, and
  // USING lstable PAX columnar tables with ANALYZE.
  std::vector<std::string> xmode_probes;

  bool operator==(const OracleTrace&) const = default;
};

struct OracleIterationStats {
  bool tlp_ran{false};
  bool tlp_agg_ran{false};
  bool unionall_ran{false};
  bool or_partition_ran{false};
  bool subq_ran{false};
  bool ssub_ran{false};
  bool cqp_ran{false};
  bool notin_ran{false};
  bool ddg_ran{false};
  bool piv_ran{false};
  bool lwn_ran{false};
  bool niv_ran{false};
  bool usp_ran{false};
  bool qualify_ran{false};
  bool dso_ran{false};
  bool norec_ran{false};
  bool pqs_ran{false};
  bool idx_ran{false};
  bool skip_ran{false};
  bool window_ran{false};
  bool topties_ran{false};
  bool dqe_ran{false};
  bool troc_ran{false};
  bool setop_ran{false};
  bool orderby_ran{false};
  bool ordinal_order_ran{false};
  bool ties_ran{false};
  bool having_ran{false};
  bool cte_ran{false};
  bool recursive_ran{false};
  bool unnest_ran{false};
  bool guard_ran{false};
  bool xmode_ran{false};
  // Set when the iteration ran no query at all because the harness database
  // could not be created (ScopedDb quota exhaustion). Kept separate so a
  // skipped iteration never reports its families as "ran".
  bool skipped{false};
};

// QPG-flavoured plan feedback: remembers EXPLAIN fingerprints and rewards
// generator flavours (search-space biases) that surface unseen plans.
class OracleSession {
 public:
  // Records the fingerprint of one executed query plan; returns true when it
  // was new.  Empty fingerprints (EXPLAIN unavailable) are ignored.
  bool ObservePlan(const std::string& fingerprint);
  // Epsilon-greedy flavour choice in [0, flavour_count); `reward` feeds the
  // discovery signal of the flavour last chosen via SelectFlavour.
  int SelectFlavour(int flavour_count);
  void RewardFlavour(int flavour, bool discovered_new_plan);
  uint64_t PlansSeen() const { return plans_.size(); }

 private:
  std::unordered_set<std::string> plans_;
  std::vector<uint64_t> rewards_;
  // Fixed seed: the oracle harness must reproduce a failing session.
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp)
  std::mt19937 rng_{42};
};

// Runs one seeded iteration.  Returns "" when every oracle held (or the
// iteration was skipped), otherwise a diagnostic with the reproduced SQL and
// both sides of the mismatch.  `trace` always receives the executed
// statements; `session` (optional) gets plan feedback.
std::string RunOracleIteration(std::mt19937& rng, bool verbose,
                               OracleIterationStats* stats = nullptr,
                               OracleTrace* trace = nullptr,
                               OracleSession* session = nullptr);

// Populates `trace` cleanly from `rng` without executing any SQL. Used by
// `RunOracleIteration` and targeted oracle shape sweeps.
void GenerateOracleTrace(std::mt19937& rng, bool is_fuzz_run, int flavour,
                         OracleTrace* trace);

// Replays only the `ordinal_order` arm from `trace` on a fresh database.
std::string ReplayOrdinalOrderTrace(const OracleTrace& trace,
                                    bool verbose = false,
                                    bool* skipped = nullptr);

// Replays a trace on a fresh throwaway database and returns "" when all
// recorded oracles hold, or the mismatch diagnostic.  `skipped`, when
// non-null, is set when no query ran because the database could not be
// created; callers that report families as "ran" must consult it first. The
// returned report is non-empty on that path too, so a replay guard that only
// checks the report (the default `skipped == nullptr`) fails loudly instead
// of treating an unexecuted trace as clean.
// When `surface_skips` is true (the replay-guard
// default), a recorded arm whose statements fail to execute is reported as
// a skip instead of being discarded — a truncated or tampered committed
// file must not pass vacuously.  The generation path passes false: its
// probes legitimately skip without being mismatches.
std::string ReplayOracleTrace(const OracleTrace& trace, bool verbose = false,
                              bool* skipped = nullptr,
                              bool surface_skips = true);

// Self-contained text format ("-- key: value" lines; one SQL per line).
std::string SerializeOracleTest(uint64_t seed, const OracleTrace& trace,
                                const std::string& failure_summary);
// Returns false on malformed input.
bool ParseOracleTest(std::string_view text, uint64_t* seed, OracleTrace* trace,
                     std::string* failure_summary);

// AMOEBA-flavoured equivalence oracle (opt-in).  Builds equivalent predicate
// pairs, executes both sides, and compares their result rows for semantic
// equivalence (wall-clock timing is not reported).
std::string RunAmoebaIteration(std::mt19937& rng, bool verbose);

// libFuzzer harness: interprets `data` as a seed for the generator.  On a
// mismatch, writes `sql_oracle_fuzz-repro-<seed>.test` into the working
// directory (after verifying the serialized form replays the mismatch) and
// aborts.
void OracleFuzzTry(const uint8_t* data, size_t size, bool verbose);

}  // namespace tinylamb

#endif  // TINYLAMB_SQL_ORACLE_FUZZER_HPP
