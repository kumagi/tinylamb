import TinylambOpt.ResearchProofs.SharedPairs.Pair_577f79e4da
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_bf36b6fa44
open TinylambOpt.ResearchProofs.SharedPairs.Pair_577f79e4da.V1 (blocked_append blocked_rebase bool_eq_of_iff countP_bool_eq_of_forall decide_pos_int endpoint_in_knots filter_and_not_count filter_flatMap_pieces head_le_mem hit_rebase knots_le_n knots_mem_n knots_mem_zero last_eq_of_mem_le length_flatMap_pieceRange mem_le_last mem_pieceRange_bounds partition_list pieceRange piece_knots piece_right_le_n range_split span_depth_contrib two_dvd_mul_consec)
open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.IntervalDeletes

namespace V1
theorem depth_eq_count_hit (rs : List Span) (i : Nat) :
    depth rs i = (rs.countP (fun r => hit r i) : Int) := by
  induction rs with
  | nil => simp [depth]
  | cons r rs ih =>
      rcases r with ⟨a, b⟩
      simp only [depth, List.countP_cons]
      have hcast (p : Bool) (c : Nat) :
          ((c + (if p then 1 else 0) : Nat) : Int) =
            ((if p then 1 else 0 : Nat) : Int) + (c : Int) := by
        cases p <;> omega
      rw [hcast (a < b && a ≤ i) (rs.countP (fun r : Span => r.1 < r.2 && r.1 ≤ i))]
      rw [hcast (a < b && b ≤ i) (rs.countP (fun r : Span => r.1 < r.2 && r.2 ≤ i))]
      rw [hcast (hit (a, b) i) (rs.countP (fun r : Span => hit r i))]
      rw [show ∀ A B C D : Int, (A + B) - (C + D) = (A - C) + (B - D) by
        intro A B C D; omega]
      rw [span_depth_contrib a b i, ← ih]
      simp only [depth]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_bf36b6fa44
