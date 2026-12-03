import Std

/-!
TPC-DS Q44 compares each candidate item's AVG with the same nullable scalar.
Both evaluators below see the same statement snapshot. The scalar is deterministic
and independent of the group. Candidate groups have already passed other guards,
and the comparison is total, with SQL UNKNOWN represented by `none`.
The physical batch may bind the scalar at its first use and filter all candidates
with that value. Empty batches observe no scalar evaluation errors.
-/

namespace TinylambOpt.ResearchProofs.QueryRewrites.SalesAndReturns.SharedHavingThreshold

variable {Row Value Err : Type}

/-- Evaluate the scalar when testing each candidate group, in input order. -/
def perGroup (scalar : Unit → Except Err (Option Value))
    (keep : Row → Option Value → Option Bool) : List Row → Except Err (List Row)
  | [] => .ok []
  | row :: rest =>
    match scalar () with
    | .error e => .error e
    | .ok v => (perGroup scalar keep rest).map
        (fun tail => if keep row v == some true then row :: tail else tail)

/-- Bind the scalar once on first demand. Only SQL TRUE passes HAVING. -/
def boundBatch (scalar : Unit → Except Err (Option Value))
    (keep : Row → Option Value → Option Bool) (rows : List Row) : Except Err (List Row) :=
  match rows with
  | [] => .ok []
  | _ :: _ => (scalar ()).map (fun v => rows.filter (fun row => keep row v == some true))

/-- Sharing preserves the exact list or the first scalar error, including NULL
thresholds, UNKNOWN comparisons, duplicate rows and empty input. -/
theorem bindThresholdOnDemand (scalar : Unit → Except Err (Option Value))
    (keep : Row → Option Value → Option Bool) (rows : List Row) :
    boundBatch scalar keep rows = perGroup scalar keep rows := by
  cases h : scalar () with
  | error e => cases rows <;> simp [boundBatch, perGroup, h, Except.map]
  | ok v =>
    have eval (xs : List Row) :
        perGroup scalar keep xs = .ok (xs.filter (fun row => keep row v == some true)) := by
      induction xs with
      | nil => rfl
      | cons row rest ih =>
        simp only [perGroup, h, ih, Except.map, List.filter_cons]
    rw [eval]
    cases rows <;> simp [boundBatch, h, Except.map]

end TinylambOpt.ResearchProofs.QueryRewrites.SalesAndReturns.SharedHavingThreshold
