import TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.LeftOuterUnmatchedReserve.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_LeftOuterUnmatchedReserve
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010.V1 (freq_sum_weighted hit_zero_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06.V1 (bcount_some nodup_eraseDups2 nodup_filterMap_eraseDups sum_congr2 sum_ite_count sum_ite_filter sum_ite_mul sum_map_add' sum_map_add_g)
open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
open TinylambOpt.ResearchGoals.QueryRewrites












/--
Exact unmatched probe count permits sizing an outer join's output before
gathering any nullable build payload: the inner product plus the unmatched
probes equals the sum of per-probe `max 1` reservations.
-/
theorem sound : LeftOuterUnmatchedReserve.Goal := by
  intro a b
  -- (a.map (fun k => (b.filter (hit k)).length)).sum = product a b
  have hprod' : product a b = ((a.filterMap id).map fun y => (b.filterMap id).count y).sum := by
    have h1 : product a b =
        ((frequency (a.filterMap id)).map (fun p => p.2 * List.count (some p.1) b)).sum := by
      simp [product, hist]
    have h2 : ((frequency (a.filterMap id)).map (fun p => p.2 * List.count (some p.1) b)).sum =
        ((a.filterMap id).map fun y => List.count (some y) b).sum :=
      freq_sum_weighted (g := fun y => List.count (some y) b) (a.filterMap id)
    have h3 : ((a.filterMap id).map fun y => List.count (some y) b).sum =
        ((a.filterMap id).map fun y => (b.filterMap id).count y).sum :=
      sum_congr2 (a.filterMap id) (fun y _ => bcount_some b y)
    rw [h1, h2, h3]
  have heach : ∀ k : Option Nat, (b.filter (hit k)).length =
      match k with
      | none => 0
      | some x => b.count (some x) := by
    intro k
    cases k with
    | none =>
        have h : hit (none : Option Nat) = fun _ => false := by
          funext y
          show ((none : Option Nat).isSome && (none == y)) = false
          simp
        rw [h]
        simp
    | some x =>
        have h : hit (some x : Option Nat) = fun y => (y == some x) := by
          funext y
          show ((some x : Option Nat).isSome && (some x == y)) = (y == some x)
          rw [show (some x : Option Nat).isSome = true from rfl, Bool.true_and, Bool.beq_comm]
        rw [h]
        show (b.filter (fun y => y == some x)).length = b.count (some x)
        rw [List.count_eq_countP, List.countP_eq_length_filter]
  have hsumc : (a.map fun k => (b.filter (hit k)).length).sum =
      ((a.filterMap id).map fun y => (b.filterMap id).count y).sum := by
    have hfilter : ∀ (l : List (Option Nat)), (l.map fun k => match k with
        | none => 0
        | some x => List.count (some x) b).sum =
        ((l.filterMap id).map (fun y => List.count (some y) b)).sum := by
      intro l
      induction l with
      | nil => simp
      | cons k t ih =>
          cases k with
          | none => simp [ih]
          | some x => simp [ih]
    rw [List.map_congr_left (fun k _ => heach k)]
    rw [hfilter]
    refine sum_congr2 (a.filterMap id) (fun y _ => bcount_some b y)
  -- Decompose max 1 n = n + [n = 0].
  have hdecomp : (a.map fun k => max 1 (b.filter (hit k)).length) =
      (a.map fun k => (b.filter (hit k)).length + if (b.filter (hit k)).length == 0 then 1 else 0) := by
    refine List.map_congr_left ?_
    intro k _
    rcases Nat.eq_zero_or_pos ((b.filter (hit k)).length) with hz | hz
    · rw [hz]
      simp
    · have hne : ¬ ((b.filter (hit k)).length = 0) := Nat.ne_of_gt hz
      have hif : ¬ ((b.filter (hit k)).length == 0) := by simpa using hne
      rw [if_neg hif]
      omega
  have hite : (a.map fun k => if (b.filter (hit k)).length == 0 then 1 else 0).sum =
      (a.filter fun k => !(b.any (hit k))).length := by
    rw [sum_ite_filter]
    refine congrArg List.length (List.filter_congr ?_)
    intro k _
    exact hit_zero_iff b k
  rw [hdecomp, sum_map_add_g, hite, hsumc, ← hprod']

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_LeftOuterUnmatchedReserve
