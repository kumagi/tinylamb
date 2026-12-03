import Std

/-!
In TPC-DS Q23 the consumer asks only whether an item has a qualifying sales
group on any date. Under a consistent item-description dependency, counts
can use (item, date) as the full group key. Each worker may saturate its
counter at the first qualifying count. Merge counts at that same key before
projecting to item membership, including when a group straddles partitions.
-/

namespace TinylambOpt.ResearchProofs.QueryRewrites.SalesAndReturns.CappedGroupMembership

/-- Merge bounded partial counters. The initial state can include earlier morsels. -/
theorem mergeSaturated (cap initial : Nat) (partials : List Nat) :
    partials.foldl (fun a n => min cap (a + min cap n)) (min cap initial) =
      min cap (initial + partials.sum) := by
  induction partials generalizing initial with
  | nil => simp
  | cons n ns ih =>
    simp only [List.foldl_cons, List.sum_cons]
    have step : min cap (min cap initial + min cap n) = min cap (initial + n) := by omega
    rw [step, ih, Nat.add_assoc]

/-- The union of items with a date above the strict cutoff is identical after
parallel capped merging. The list of candidate dates may include empty groups. -/
theorem frequentItemAfterMerge {Item Day : Type} [DecidableEq Item] [DecidableEq Day]
    (shards : List (List (Item × Day))) (days : List Day) (item : Item) (cut : Nat) :
    days.any (fun day =>
      let partials := shards.map (List.count (item, day))
      let cap := cut + 1
      (partials.foldl (fun a n => min cap (a + min cap n)) 0) == cap) =
    days.any (fun day => decide (cut < shards.flatten.count (item, day))) := by
  apply List.any_congr rfl
  intro day
  have h := mergeSaturated (cut + 1) 0 (shards.map (List.count (item, day)))
  simp only [Nat.min_zero, Nat.zero_add] at h
  dsimp only
  rw [h, List.count_flatten]
  apply Bool.eq_iff_iff.mpr
  simp only [beq_iff_eq, decide_eq_true_eq]
  omega

end TinylambOpt.ResearchProofs.QueryRewrites.SalesAndReturns.CappedGroupMembership
