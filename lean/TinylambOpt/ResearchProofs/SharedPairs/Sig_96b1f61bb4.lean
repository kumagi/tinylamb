import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_96b1f61bb4
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Submask
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem submasks_pairwise_lt (x : Nat) : (submasks x).Pairwise (· < ·) := by
  unfold submasks
  suffices h : ∀ (bs : List Nat) (acc : List Nat),
      acc.Pairwise (· < ·) →
      (∀ b ∈ bs, ∀ z ∈ acc, z < 2 ^ b) →
      bs.Pairwise (· < ·) →
      (bs.foldl (fun acc bit => acc ++ acc.map (· + 2 ^ bit)) acc).Pairwise (· < ·) by
    refine h _ [0] (by simp) ?_ ?_
    · intro b hb z hz; simp at hz; subst hz; exact Nat.pow_pos (by decide)
    · have hrange : (List.range (width x)).Pairwise (fun a b => a < b) := by
        rw [List.pairwise_iff_getElem]
        intro i j hi hj hij
        rw [List.getElem_range hi, List.getElem_range hj]
        exact hij
      exact List.Pairwise.filter x.testBit hrange
  intro bs acc hacc hbound hbs
  induction bs generalizing acc with
  | nil => simpa
  | cons b bs ih =>
    simp only [List.foldl_cons]
    apply ih
    · rw [List.pairwise_append]
      refine ⟨hacc, ?_, ?_⟩
      · rw [List.pairwise_map]; exact List.Pairwise.imp (fun {a b} h => by omega) hacc
      · intro a ha c hc
        simp only [List.mem_map] at hc
        rcases hc with ⟨a', ha', rfl⟩
        have : a < 2 ^ b := hbound b List.mem_cons_self a ha
        omega
    · intro b' hb' z hz
      simp only [List.mem_append, List.mem_map] at hz
      have hbb' : b < b' := (List.pairwise_cons.mp hbs).1 b' hb'
      rcases hz with hz | ⟨z', hz', rfl⟩
      · have : z < 2 ^ b := hbound b List.mem_cons_self z hz
        exact Nat.lt_of_lt_of_le this (Nat.pow_le_pow_right (by decide) (by omega))
      · have : z' < 2 ^ b := hbound b List.mem_cons_self z' hz'
        calc z' + 2 ^ b < 2 ^ b + 2 ^ b := by omega
          _ = 2 ^ (b + 1) := by rw [Nat.pow_succ]; omega
          _ ≤ 2 ^ b' := Nat.pow_le_pow_right (by decide) hbb'
    · exact (List.pairwise_cons.mp hbs).2

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_96b1f61bb4
