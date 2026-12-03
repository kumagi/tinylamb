import Std

/-!
After Q44's HAVING, each item has a comparable, non-NULL profit score.
Integers below are order codes: equality of codes must agree with SQL peer
equality. From the start and width of a peer group in one ascending ordering,
both SQL ranks can be obtained without ordering the same rows twice.
-/

namespace TinylambOpt.ResearchProofs.QueryRewrites.SalesAndReturns.OppositePeerRanks

/-- Counts partition the input even when many distinct items share a score. -/
theorem peerPartition (scores : List Int) (x : Int) :
    scores.countP (· < x) + scores.count x + scores.countP (x < ·) = scores.length := by
  induction scores with
  | nil => rfl
  | cons y ys ih =>
    simp only [List.countP_cons, List.count_cons, List.length_cons, beq_iff_eq, decide_eq_true_eq]
    split <;> split <;> split <;> omega

/-- The first position of the peer group is its ascending rank. In descending
order the preceding rows are precisely the suffix after the entire peer group.
All rows in the group receive the same pair, including ties at either cutoff. -/
theorem ranksFromOneOrdering (scores : List Int) (x : Int) (start width : Nat)
    (hstart : start = scores.countP (· < x)) (hwidth : width = scores.count x) :
    (start + 1, scores.length - (start + width) + 1) =
      (scores.countP (· < x) + 1, scores.countP (x < ·) + 1) := by
  subst start
  subst width
  have partition := peerPartition scores x
  exact Prod.ext rfl (by omega)

end TinylambOpt.ResearchProofs.QueryRewrites.SalesAndReturns.OppositePeerRanks
