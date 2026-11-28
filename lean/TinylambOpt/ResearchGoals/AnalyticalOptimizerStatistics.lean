import TinylambOpt.ResearchGoals.QueryRewrites.Common
import TinylambOpt.ResearchGoals.AnalyticsWorkloads.Common

/-!
Open contracts for using statistics to choose analytical plans. All relations are
bags from one snapshot. Counts used as certificates are exact; a sample or a
cost estimate alone cannot certify that a SQL result is empty. Work, bytes and
time are separate quantities. The cost contracts compare the stated units only.
-/

namespace TinylambOpt.ResearchGoals.AnalyticalOptimizerStatistics

open QueryRewrites (forKey frequency)
open AnalyticsWorkloads (summarize zero plus)

/-- Estimate an intersection on a nullable column by subtracting cumulative
ranks. Test duplicate endpoints, all four open/closed cases and inverted bounds
before sharing one interval estimator between a scan and its parent selection. -/
def IntervalFromEndpointRanks.Goal : Prop :=
  ∀ (rows : List (Option Int)) (lo hi : Int) (includeLo includeHi : Bool),
    let xs := rows.filterMap id
    let below := fun x => if includeLo then decide (x < lo) else decide (x ≤ lo)
    let through := fun x => if includeHi then decide (x ≤ hi) else decide (x < hi)
    xs.countP (fun x => !below x && through x) = xs.countP through - xs.countP below

/-- H2/H4: even exact single-column frequency tables leave a factor of n
undetermined in the allocation for a composite GROUP BY. Compare a full grid
with repeated dependent pairs; both histograms must agree at every key. -/
def JointOccupancyAmbiguity.Goal : Prop :=
  ∀ n : Nat, 1 < n → ∃ a b : List (Nat × Nat),
    a.length = n*n ∧ b.length = a.length ∧
    (∀ k, (a.map Prod.fst).count k = (b.map Prod.fst).count k ∧
          (a.map Prod.snd).count k = (b.map Prod.snd).count k) ∧
    a.eraseDups.length = n ∧ b.eraseDups.length = n*n

/-- A composite equijoin can be empty with n matches on each individual key
and with unique tuples on both sides. Stress the single-key floor in costing. -/
def CompositeMatchFloorGap.Goal : Prop :=
  ∀ n : Nat, 1 < n → ∃ a b : List (Nat × Nat),
    a.Nodup ∧ b.Nodup ∧ a.length = n ∧ b.length = n ∧
    (a.map fun p => (b.map Prod.fst).count p.1).sum = n ∧
    (a.map fun p => (b.map Prod.snd).count p.2).sum = n ∧
    (a.map b.count).sum = 0

/-- J3: compare a stratified exact year synopsis with independent selectivities.
Subtract conditional ranks only for selected dimension keys. Repeated keys
in the dimension represent INNER JOIN multiplicity; NULL years never pass. -/
def ConditionalDimensionRangeMass.Goal : Prop :=
  ∀ (titles : List (Nat × Option Int)) (dimensionKeys : List Nat) (lo hi : Int),
    let mass := fun k =>
      let ys := (forKey titles k).filterMap id
      ys.countP (fun y => decide (y ≤ hi)) - ys.countP (fun y => decide (y < lo))
    ((frequency dimensionKeys).map (fun (k,n) => n * mass k)).sum =
      (titles.map (fun (k,y) =>
        if y.any (fun v => decide (lo ≤ v ∧ v ≤ hi)) then dimensionKeys.count k else 0)).sum

/-- C2/C3: a one-count error on a link to a popular next-hop key matters more
than the same error on a cold link. Compare filtered histograms per alias;
keys omitted from the estimate must be represented by zero on the full domain. -/
def DownstreamFanoutError.Goal : Prop :=
  ∀ (keys : List Nat) (estimate observed nextDegree : Nat → Nat),
    keys.Nodup →
    let gap := fun (a b : Nat) => ((a : Int) - (b : Int)).natAbs
    gap ((keys.map (fun k => estimate k * nextDegree k)).sum)
        ((keys.map (fun k => observed k * nextDegree k)).sum) ≤
      (keys.map (fun k => gap (estimate k) (observed k) * nextDegree k)).sum

/-- A zero-hit sample still leaves room for joining rows. Bound missed join
pairs from the count of uninspected rows and an exact degree cap on those
rows only. Use this bound to prioritize a probe, including a zero-cap case. -/
def UnseenJoinMass.Goal : Prop :=
  ∀ (observed unseen dim : List Nat) (passes : Nat → Bool) (degreeCap : Nat),
    (∀ k ∈ unseen, passes k = true → dim.count k ≤ degreeCap) →
    ((observed.filter passes).map dim.count).sum ≤
        (((observed ++ unseen).filter passes).map dim.count).sum ∧
    (((observed ++ unseen).filter passes).map dim.count).sum ≤
        ((observed.filter passes).map dim.count).sum + unseen.length * degreeCap

/-- Cost of expanding or grouping a forum, in units of row visits. The grouped
path reads both inputs and visits each grouped message year once more. Shared
scan, final result ordering and transfer are outside this comparison. -/
structure ForumCost where
  members : Nat
  messages : Nat
  years : Nat
  deriving DecidableEq

def expanded (f : ForumCost) := f.members * f.messages
def grouped (f : ForumCost) := f.members + f.messages + f.years

/-- L2: allocate at most k equal-size slots to per-forum early aggregation.
Rank by positive saved work, not message count. Compare against every feasible
subset, including the empty one when no forum pays for grouping. -/
def BudgetedForumGrouping.Goal : Prop :=
  ∀ (forums : List Nat) (cost : Nat → ForumCost) (k : Nat) (other : List Nat),
    forums.Nodup → other.Nodup → (∀ f ∈ other, f ∈ forums) → other.length ≤ k →
    let gain := fun f => expanded (cost f) - grouped (cost f)
    let chosen := (((forums.filter (fun f => 0 < gain f)).mergeSort
      (fun a b => decide (gain b ≤ gain a))).take k)
    let work := fun (fs : List Nat) => (forums.map fun f =>
      if fs.contains f then grouped (cost f) else expanded (cost f)).sum
    work chosen ≤ work other

/-- H2/H4: count excess live per-worker hash states from replication of
composite groups. The difference from a single global table is the number
of extra owners per distinct group, including the SQL NULL grouping class. -/
def ParallelGroupStateReplication.Goal : Prop :=
  ∀ workers : List (List (Option Nat × Option Nat)),
    let groups := workers.flatten.eraseDups
    (workers.map (fun w => w.eraseDups.length)).sum =
      groups.length + (groups.map (fun g => workers.countP (·.contains g) - 1)).sum

/-- Public BI: pre-group by the input of a deterministic, total label expression.
Merge the full group-presence/count/valid-count/exact-sum state even when
different fine keys map to the same nullable label. This also supplies the
numerator and denominator of AVG, including an all-NULL target group. -/
def PregroupExpressionAverage.Goal : Prop :=
  ∀ (rows : List (Option String × Option Int)) (label : Option String → Option Nat)
    (target : Option Nat),
    let keys := (rows.map Prod.fst).eraseDups
    let partials := (keys.filter (fun k => label k == target)).map fun k =>
      summarize (forKey rows k)
    partials.foldl plus zero =
      summarize ((rows.filter (fun r => label r.1 == target)).map Prod.snd)

/-- Price Public BI's expression pre-grouping when evaluation cost varies
with the actual string. This gives the exact break-even condition after
charging per-row lookup and per-fine-key merge, also for unique keys. -/
def ExpressionRegroupBreakEven.Goal : Prop :=
  ∀ (keys : List (Option String)) (evalCost : Option String → Nat) (lookup merge : Nat),
    let freq := frequency keys
    (keys.length * lookup + (freq.map (fun (k,_) => evalCost k + merge)).sum <
      (keys.map evalCost).sum) ↔
    (keys.length * lookup + freq.length * merge <
      (freq.map (fun (k,n) => (n-1) * evalCost k)).sum)

/-- Equal row selectivity can reverse the choice of a compressed scan and
row lookups. Rearrange the same qualifying and rejected rows among equal-sized
chunks. A zone rejection is exact; each surviving chunk costs its full size
and an index costs two units per qualifying row. Require strict wins both ways. -/
def LayoutReversesScanChoice.Goal : Prop :=
  ∀ width : Nat, 2 < width → ∃ packed scattered : List (List Bool),
    packed.flatten.Perm scattered.flatten ∧
    packed.length = width ∧ scattered.length = width ∧
    (∀ c ∈ packed ++ scattered, c.length = width) ∧
    packed.flatten.count true = width ∧
    let scan := fun (cs : List (List Bool)) => width * cs.countP (·.contains true)
    scan packed < 2*width ∧ 2*width < scan scattered

/-- Both hash join orientations read the same two compressed inputs. For
arbitrarily many rows, the smaller build can spill while the larger fits
once projection is respected. Widths here are retained bytes per tuple;
the model charges one unit per build row plus written and reread excess. -/
def ProjectedBuildReversesCost.Goal : Prop :=
  ∀ n : Nat, 0 < n → ∃ narrow wide budget : Nat,
    0 < narrow ∧ narrow < wide ∧
    2*n*narrow ≤ budget ∧ budget < n*wide ∧
    let bill := fun (rows bytes : Nat) => rows + 2*(rows*bytes - budget)
    bill (2*n) narrow < bill n wide

/-- EXPLAIN edge counters for one execution. Endpoints are physical operator
IDs; a synthetic external source/sink may sit outside the selected region. -/
structure EdgeCount where
  src : Nat
  dst : Nat
  rows : Nat

/-- Fusing a region of physical operators must cancel all internal transfers
in net row accounting, including branches and repeated batches. Compare the
actual boundary with the sum of per-node signed counters before using traces
to attribute a cardinality error. This does not recover unobserved inner rows. -/
def FusedRegionRowAccounting.Goal : Prop :=
  ∀ (events : List EdgeCount) (nodes : List Nat), nodes.Nodup →
    let volume := fun (p : EdgeCount → Bool) => ((events.filter p).map EdgeCount.rows).sum
    let net := fun i => (volume (fun e => e.dst == i) : Int) - volume (fun e => e.src == i)
    (nodes.map net).sum =
      (volume (fun e => !nodes.contains e.src && nodes.contains e.dst) : Int) -
       volume (fun e => nodes.contains e.src && !nodes.contains e.dst)

/-- Estimated work of one physical candidate as input grows past its in-memory
capacity. The slope beyond the threshold includes the marginal spill I/O. -/
structure SpillCurve where
  startup : Nat
  perRow : Nat
  capacity : Nat
  perSpilledRow : Nat

def workAt (p : SpillCurve) (n : Nat) :=
  p.startup + p.perRow * n + p.perSpilledRow * (n - p.capacity)

/-- Cascades can discard a dominated alternative with the same required
physical properties on an entire cardinality interval. Check both spill
thresholds inside the interval as well as its endpoints; keep both candidates
when the curves cross. This model assumes one spill regime per candidate. -/
def SpillThresholdDominance.Goal : Prop :=
  ∀ (a b : SpillCurve) (lo hi : Nat), lo ≤ hi →
    (∀ n ∈ [lo, hi, a.capacity, b.capacity], lo ≤ n → n ≤ hi → workAt a n ≤ workAt b n) →
    ∀ n, lo ≤ n → n ≤ hi → workAt a n ≤ workAt b n

/-- A four-table equijoin chain A(x), B(x,y), C(y,z), D(z). Even with exact
base-edge counts, retaining just the cheapest first edge can make a connected
left-deep search arbitrarily expensive in intermediate rows. The two plans
share the final join bag and the scan work; require a nonempty final result. -/
def CheapestEdgeSearchRegret.Goal : Prop :=
  ∀ factor : Nat, ∃ (a d : List Nat) (b c : List (Nat × Nat)),
    let ab := b.flatMap fun (x,y) => List.replicate (a.count x) y
    let cd := c.flatMap fun (y,z) => List.replicate (d.count z) y
    let bc := (b.map fun p => (c.map Prod.fst).count p.2).sum
    let abc := (ab.map fun y => (c.map Prod.fst).count y).sum
    let bcd := (cd.map fun y => (b.map Prod.snd).count y).sum
    ab.length < cd.length ∧ ab.length < bc ∧
    0 < (ab.map cd.count).sum ∧
    factor * (cd.length + bcd) < ab.length + abc

end TinylambOpt.ResearchGoals.AnalyticalOptimizerStatistics
