import TinylambOpt.ResearchProofs.SharedPairs.Pair_a60278467b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7b50106d84
import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0559f17e20

/-!
A scan can skip or partially decode compressed frames while preserving selected values
and their positions.

Proved

- `PatchedOctet.BoundedRaw` — A forced frame cap still limits worst-case expansion to
  raw cells and per-frame overhead.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_PatchedOctet_BoundedRaw
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0559f17e20.V1 (ubytes_le_iff uleb_len_le_ubytes)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a60278467b.V1 (chosen_le_raw fixed_len little_len lt_two_pow_width ubytes_mono uleb_len_le_one uleb_len_le_succ uleb_len_pos uleb_len_succ width_eq width_le_iff width_mono)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7b50106d84.V1 (exists_good mod_succ_of_lt mod_zero_of_pred pageLimit_succ_of_mod parts_sum_length)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.PatchedOctet

/-! Local copies of the wire-size lemmas needed for the ULEB charge. -/












/-! A partition of `xs` into few pages of at most `cap` rows exists in `parts`. -/






/-! The byte charge of a page is at most its raw length. -/




private theorem charge_le_bound (ps : List (List Nat)) (cap : Nat) :
    (∀ p ∈ ps, p.length ≤ cap) →
    charge write 0 ps ≤ (ps.map List.length).sum * 4 + ps.length * (1 + ubytes cap) := by
  unfold charge
  induction ps with
  | nil => simp
  | cons p ps ih =>
      intro hall
      have hp : p.length ≤ cap := hall p (by simp)
      have htail : ∀ q ∈ ps, q.length ≤ cap := by
        intro q hq
        exact hall q (by simp [hq])
      have hi := ih htail
      have hc := chosen_le_raw write p
      have huleb : (uleb p.length).length ≤ ubytes cap :=
        Nat.le_trans (uleb_len_le_ubytes p.length) (ubytes_mono hp)
      simp only [List.map_cons, List.sum_cons, List.length_cons, Nat.zero_add] at hi ⊢
      have hmul1 : (p.length + (ps.map List.length).sum) * 4 =
          4 * p.length + (ps.map List.length).sum * 4 := by omega
      have hmul2 : (ps.length + 1) * (1 + ubytes cap) =
          ps.length * (1 + ubytes cap) + (1 + ubytes cap) := by
        rw [Nat.add_mul]
        simp
      rw [hmul1, hmul2]
      omega

theorem sound_BoundedRaw : PatchedOctet.BoundedRaw.Goal := by
  intro xs cap s hcap hb
  rcases exists_good cap hcap xs with ⟨ps, hpsmem, hpsle, hpscnt, _⟩
  have hfilter : ps ∈ (parts xs).filter (fun qs => qs.all (fun p => p.length ≤ cap)) := by
    simp only [List.mem_filter]
    refine ⟨hpsmem, ?_⟩
    exact List.all_eq_true.mpr (by intro p hp; simpa using (hpsle p hp))
  have hs_le : s ≤ charge write 0 ps := by
    unfold budget at hb
    have hmin := (List.min?_eq_some_iff.mp hb).2
    exact hmin (charge write 0 ps) (List.mem_map.mpr ⟨ps, hfilter, rfl⟩)
  have hsum : xs.length = (ps.map List.length).sum := parts_sum_length xs ps hpsmem
  have hcharge := charge_le_bound ps cap hpsle
  rw [← hsum] at hcharge
  have hbound : charge write 0 ps ≤ xs.length * 4 + pageLimit xs.length cap * (1 + ubytes cap) := by
    calc
      charge write 0 ps ≤ xs.length * 4 + ps.length * (1 + ubytes cap) := hcharge
      _ ≤ xs.length * 4 + pageLimit xs.length cap * (1 + ubytes cap) := by
        exact Nat.add_le_add_left (Nat.mul_le_mul_right _ hpscnt) _
  exact Nat.le_trans hs_le hbound

end TinylambOpt.ResearchProofs.StorageExecution.Goal_FrameSelection_PatchedOctet_BoundedRaw
