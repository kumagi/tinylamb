import Std

/-!
# Unconditional block sum/avg reuse under zone-map pruning

Models block-level zone-map pruning, unconditional inner aggregation without
per-row date predicate evaluation on fully covered blocks, and shared
`discPrice` / `(sumQty, cntQty)` accumulator state (as used in TPC-H Q01 and
TPC-DS Q17/Q35, backed by `table/pax_chunk/pax_chunk_aggregate.cpp`).

Reference computation (`refScan`): evaluates `shipdate ≤ cutoff` per row across
all blocks and computes each aggregate expression independently on matching
rows.
Optimized computation (`optScan`): skips blocks whose `minDate > cutoff`, runs
an unconditional row fold on non-null blocks whose `maxDate ≤ cutoff`, and
otherwise evaluates `datePasses` per row while updating all aggregates in one
pass.

Main theorem `sound` proves `Goal`: when every block satisfies
`ValidBlockHeader`, `optScan` produces the exact `AggOut` of `refScan`, and
executes zero per-row date checks whenever every block is non-null and
covered by `cutoff`.
-/

namespace TinylambOpt.Storage.UnconditionalBlockSumAvgReuse

structure Row where
  shipdate : Option Int
  qty : Option Int
  price : Int
  disc : Int
  tax : Int
  deriving DecidableEq

structure Block where
  minDate : Int
  maxDate : Int
  hasNullDate : Bool
  rows : List Row
  deriving DecidableEq

def ValidBlockHeader (b : Block) : Prop :=
  ∀ r ∈ b.rows,
    match r.shipdate with
    | none => b.hasNullDate = true
    | some d => b.minDate ≤ d ∧ d ≤ b.maxDate

def datePasses (cutoff : Int) : Option Int → Bool
  | none => false
  | some d => decide (d ≤ cutoff)

structure AggOut where
  sumQty : Option Int := none
  cntQty : Nat := 0
  sumDiscPrice : Option Int := none
  sumCharge : Option Int := none
  cntStar : Nat := 0
  deriving DecidableEq

def addOptInt (cur : Option Int) (v : Int) : Option Int :=
  match cur with
  | none => some v
  | some s => some (s + v)

def stepRow (acc : AggOut) (r : Row) : AggOut :=
  let (sq, cq) :=
    match r.qty with
    | none => (acc.sumQty, acc.cntQty)
    | some q => (addOptInt acc.sumQty q, acc.cntQty + 1)
  let discPrice := r.price * (100 - r.disc)
  let charge := discPrice * (100 + r.tax)
  { sumQty := sq
    cntQty := cq
    sumDiscPrice := addOptInt acc.sumDiscPrice discPrice
    sumCharge := addOptInt acc.sumCharge charge
    cntStar := acc.cntStar + 1 }

/-- Reference: evaluate `shipdate ≤ cutoff` per row across all blocks and
    compute each aggregate expression independently on matching rows. -/
def refScan (cutoff : Int) (bs : List Block) : AggOut :=
  let flat := bs.flatMap Block.rows
  let passing := flat.filter (fun r => datePasses cutoff r.shipdate)
  { sumQty :=
      passing.foldl (fun a r => match r.qty with | none => a | some q => addOptInt a q) none
    cntQty := (passing.filter (fun r => r.qty.isSome)).length
    sumDiscPrice :=
      passing.foldl (fun a r => addOptInt a (r.price * (100 - r.disc))) none
    sumCharge :=
      passing.foldl
        (fun a r => addOptInt a ((r.price * (100 - r.disc)) * (100 + r.tax))) none
    cntStar := passing.length }

structure ScanResult where
  out : AggOut
  dateChecks : Nat
  deriving DecidableEq

/-- Optimized block-skip + unconditional loop + shared `discPrice` &
    `(sumQty, cntQty)` accumulator. -/
def optScan (cutoff : Int) (bs : List Block) : ScanResult :=
  bs.foldl
    (fun (st : ScanResult) (b : Block) =>
      if cutoff < b.minDate then
        st
      else if !b.hasNullDate && b.maxDate ≤ cutoff then
        { out := b.rows.foldl stepRow st.out
          dateChecks := st.dateChecks }
      else
        let out' :=
          b.rows.foldl
            (fun acc r => if datePasses cutoff r.shipdate then stepRow acc r else acc)
            st.out
        { out := out'
          dateChecks := st.dateChecks + b.rows.length })
    { out := {}, dateChecks := 0 }

/-- Using `cntStar` instead of `cntQty` for `AVG(qty)` disagrees when `qty`
    is NULL on a passing row. -/
def badAvgUsesCountStar (cutoff : Int) (bs : List Block) : Nat :=
  (refScan cutoff bs).cntStar

/-- Block-level zone-map pruning, unconditional inner loop without per-row date
    predicate evaluation, and shared `discPrice` / `(sumQty, cntQty)` state
    match independent SQL aggregates when headers are valid, while executing
    zero date checks on fully covered or excluded blocks. -/
def Goal : Prop :=
  ∀ (cutoff : Int) (bs : List Block),
    (∀ b ∈ bs, ValidBlockHeader b) →
      let res := optScan cutoff bs
      res.out = refScan cutoff bs ∧
      ((∀ b ∈ bs, b.hasNullDate = false ∧ b.maxDate ≤ cutoff) →
        res.dateChecks = 0)

/-! ## Small list helpers -/

private theorem filter_all_true {α : Type} (p : α → Bool) (l : List α)
    (h : ∀ x ∈ l, p x = true) : l.filter p = l := by
  induction l with
  | nil => rfl
  | cons x l ih =>
      rw [List.filter_cons_of_pos (p := p) (h x (List.mem_cons_self)),
        ih (fun y hy => h y (List.mem_cons_of_mem x hy))]

private theorem filter_all_false {α : Type} (p : α → Bool) (l : List α)
    (h : ∀ x ∈ l, p x = false) : l.filter p = [] := by
  rw [List.filter_eq_nil_iff]
  intro x hx hp
  rw [h x hx] at hp
  simp at hp

private theorem foldl_if_filter {α β : Type} (p : α → Bool) (f : β → α → β) :
    ∀ (l : List α) (init : β),
      l.foldl (fun acc x => if p x then f acc x else acc) init = (l.filter p).foldl f init := by
  intro l
  induction l with
  | nil => intro init; rfl
  | cons a l ih =>
      intro init
      cases hp : p a <;> simp [hp, ih]

/-! ## Header reasoning -/

private theorem skip_rows_fail (cutoff : Int) (b : Block) (hb : ValidBlockHeader b)
    (hcut : cutoff < b.minDate) :
    ∀ r ∈ b.rows, datePasses cutoff r.shipdate = false := by
  intro r hr
  cases hrs : r.shipdate with
  | none => simp [datePasses]
  | some d =>
      have hbnd := hb r hr
      simp [hrs] at hbnd
      have hnd : ¬ d ≤ cutoff := by omega
      simp [datePasses, hnd]

private theorem cover_rows_pass (cutoff : Int) (b : Block) (hb : ValidBlockHeader b)
    (hnfalse : b.hasNullDate = false) (hmax : b.maxDate ≤ cutoff) :
    ∀ r ∈ b.rows, datePasses cutoff r.shipdate = true := by
  intro r hr
  cases hrs : r.shipdate with
  | none =>
      have hnull : b.hasNullDate = true := by simpa [hrs] using hb r hr
      rw [hnfalse] at hnull
      simp at hnull
  | some d =>
      have hbnd := hb r hr
      simp [hrs] at hbnd
      have hd : d ≤ cutoff := by omega
      simp [datePasses, hd]

/-! ## Aggregate fold commutes with the independent projections -/

private theorem foldl_stepRow_eq (rs : List Row) (acc : AggOut) :
    rs.foldl stepRow acc =
      { sumQty := rs.foldl (fun a r => match r.qty with | none => a | some q => addOptInt a q) acc.sumQty
        cntQty := acc.cntQty + (rs.filter (fun r => r.qty.isSome)).length
        sumDiscPrice := rs.foldl (fun a r => addOptInt a (r.price * (100 - r.disc))) acc.sumDiscPrice
        sumCharge := rs.foldl (fun a r => addOptInt a ((r.price * (100 - r.disc)) * (100 + r.tax))) acc.sumCharge
        cntStar := acc.cntStar + rs.length } := by
  induction rs generalizing acc with
  | nil => simp
  | cons r rs ih =>
      cases hq : r.qty with
      | none => simp [List.foldl_cons, ih, stepRow, hq] <;> omega
      | some q => simp [List.foldl_cons, ih, stepRow, hq] <;> omega

/-! ## Per-block behaviour -/

private def blockStep (cutoff : Int) (st : ScanResult) (b : Block) : ScanResult :=
  if cutoff < b.minDate then st
  else if !b.hasNullDate && b.maxDate ≤ cutoff then
    { out := b.rows.foldl stepRow st.out, dateChecks := st.dateChecks }
  else
    let out' :=
      b.rows.foldl
        (fun acc r => if datePasses cutoff r.shipdate then stepRow acc r else acc) st.out
    { out := out', dateChecks := st.dateChecks + b.rows.length }

private theorem block_out (cutoff : Int) (b : Block) (hb : ValidBlockHeader b) (st : ScanResult) :
    (blockStep cutoff st b).out =
      (b.rows.filter (fun r => datePasses cutoff r.shipdate)).foldl stepRow st.out := by
  by_cases hskip : cutoff < b.minDate
  · have hf : b.rows.filter (fun r => datePasses cutoff r.shipdate) = [] :=
      filter_all_false _ _ (skip_rows_fail cutoff b hb hskip)
    simp [blockStep, hskip, hf]
  · by_cases hcover : (!b.hasNullDate && b.maxDate ≤ cutoff) = true
    · have hnfalse : b.hasNullDate = false := by
        cases hbn : b.hasNullDate with
        | true => simp [hbn] at hcover
        | false => rfl
      have hmax : b.maxDate ≤ cutoff := by
        simpa [hnfalse] using hcover
      have hf : b.rows.filter (fun r => datePasses cutoff r.shipdate) = b.rows :=
        filter_all_true _ _ (cover_rows_pass cutoff b hb hnfalse hmax)
      simp [blockStep, hskip, hcover, hf]
    · have hif := foldl_if_filter (fun r => datePasses cutoff r.shipdate) stepRow b.rows st.out
      simp [blockStep, hskip, hcover, hif]

/-! ## Whole-scan fold invariants -/

private theorem flatMap_pass (cutoff : Int) :
    ∀ bs : List Block,
      (bs.flatMap Block.rows).filter (fun r => datePasses cutoff r.shipdate) =
        bs.flatMap (fun b => b.rows.filter (fun r => datePasses cutoff r.shipdate)) := by
  intro bs
  induction bs with
  | nil => rfl
  | cons b bs ih => simp [List.flatMap_cons, List.filter_append, ih]

private theorem blocks_fold_inv (cutoff : Int) :
    ∀ (bs : List Block) (st : ScanResult),
      (∀ b ∈ bs, ValidBlockHeader b) →
      (bs.foldl (blockStep cutoff) st).out =
        (bs.flatMap (fun b => b.rows.filter (fun r => datePasses cutoff r.shipdate))).foldl
          stepRow st.out := by
  intro bs
  induction bs with
  | nil => intro st _; simp
  | cons b bs ih =>
      intro st hv
      have hb : ValidBlockHeader b := hv b (by simp)
      have hrest : ∀ x ∈ bs, ValidBlockHeader x := fun x hx => hv x (by simp [hx])
      rw [List.foldl_cons]
      rw [ih (blockStep cutoff st b) hrest]
      rw [block_out cutoff b hb st]
      simp [List.flatMap_cons, List.foldl_append]

private theorem dateChecks_zero (cutoff : Int) :
    ∀ (bs : List Block) (st : ScanResult),
      (∀ b ∈ bs, b.hasNullDate = false ∧ b.maxDate ≤ cutoff) →
      (bs.foldl (blockStep cutoff) st).dateChecks = st.dateChecks := by
  intro bs
  induction bs with
  | nil => intro st _; simp
  | cons b bs ih =>
      intro st hv
      have hb := hv b (by simp)
      have hrest : ∀ x ∈ bs, x.hasNullDate = false ∧ x.maxDate ≤ cutoff :=
        fun x hx => hv x (by simp [hx])
      have hcond : (!b.hasNullDate && b.maxDate ≤ cutoff) = true := by
        simp [hb.1, hb.2]
      have hd : (blockStep cutoff st b).dateChecks = st.dateChecks := by
        by_cases hskip : cutoff < b.minDate
        · simp [blockStep, hskip]
        · simp [blockStep, hskip, hcond]
      rw [List.foldl_cons]
      rw [ih (blockStep cutoff st b) hrest]
      exact hd

/-! ## Main theorem -/

theorem sound : Goal := by
  intro cutoff bs hval
  dsimp only
  constructor
  · change (bs.foldl (blockStep cutoff) { out := {}, dateChecks := 0 }).out = refScan cutoff bs
    have hinv := blocks_fold_inv cutoff bs { out := {}, dateChecks := 0 } hval
    rw [hinv]
    rw [← flatMap_pass cutoff bs]
    rw [foldl_stepRow_eq]
    simp [refScan]
  · intro hcover
    change (bs.foldl (blockStep cutoff) { out := {}, dateChecks := 0 }).dateChecks = 0
    exact dateChecks_zero cutoff bs { out := {}, dateChecks := 0 } hcover

/-! ## Concrete regression checks -/

private def bPass : Block :=
  { minDate := 100, maxDate := 120, hasNullDate := false
    rows :=
      [ { shipdate := some 100, qty := some 10, price := 50, disc := 5, tax := 8 }
      , { shipdate := some 120, qty := none, price := 20, disc := 0, tax := 10 }
      ] }

private def bSkip : Block :=
  { minDate := 200, maxDate := 250, hasNullDate := true
    rows :=
      [ { shipdate := none, qty := some 99, price := 10, disc := 0, tax := 0 }
      , { shipdate := some 210, qty := some 88, price := 10, disc := 0, tax := 0 }
      ] }

example :
    optScan 150 [bPass, bSkip] = { out := refScan 150 [bPass, bSkip], dateChecks := 0 } ∧
    (refScan 150 [bPass, bSkip]).cntQty = 1 ∧
    badAvgUsesCountStar 150 [bPass, bSkip] = 2 := by
  decide

example :
    optScan 150 ([] : List Block) = { out := refScan 150 [], dateChecks := 0 } := by
  decide

end TinylambOpt.Storage.UnconditionalBlockSumAvgReuse
