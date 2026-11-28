import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_e067ad7294
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem parts_flatten (xs : List Nat) (ps : List (List Nat))
    (h : ps ∈ parts xs) : ps.flatten = xs := by
  induction xs generalizing ps with
  | nil =>
      simp [parts] at h
      simp [h]
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at h
      rcases h with ⟨ps', hps', hmem⟩
      have hflat := ih ps' hps'
      cases ps' with
      | nil =>
          dsimp only at hmem
          have hsing : ps = [[x]] := by simpa using hmem
          subst ps
          simp [hflat]
      | cons a rest =>
          dsimp only at hmem
          have hcases : ps = [x] :: a :: rest ∨ ps = (x :: a) :: rest := by
            simpa only [List.mem_cons, List.not_mem_nil, or_false] using hmem
          rcases hcases with rfl | rfl <;>
            simpa [List.flatten_cons] using congrArg (List.cons x) hflat

theorem parts_prepend (xs : List Nat) (k : Nat) (tail : List (List Nat))
    (hk : 0 < k) (hklen : k ≤ xs.length) (htail : tail ∈ parts (xs.drop k)) :
    xs.take k :: tail ∈ parts xs := by
  induction k generalizing xs with
  | zero => omega
  | succ k ih =>
      cases xs with
      | nil => simp at hklen
      | cons x xs =>
          simp only [List.length_cons] at hklen
          cases k with
          | zero =>
              cases tail with
              | nil =>
                  have hnil : xs = [] := by simpa using parts_flatten xs [] htail
                  subst xs
                  simp [parts]
              | cons a rest =>
                  rw [parts]
                  exact List.mem_flatMap.mpr ⟨a :: rest, htail, by simp⟩
          | succ k' =>
              rw [List.take_succ_cons]
              rw [List.drop_succ_cons] at htail
              rw [parts]
              exact List.mem_flatMap.mpr ⟨xs.take (k' + 1) :: tail,
                ih xs (by omega) (by omega) htail, by simp⟩

theorem pageLimit_zero (cap : Nat) (hcap : 0 < cap) : pageLimit 0 cap = 0 := by
  unfold pageLimit
  rw [Nat.div_eq_of_lt]
  omega

theorem pageLimit_succ_chunk (n cap : Nat) (hcap : 0 < cap) (hgt : cap < n) :
    pageLimit n cap = 1 + pageLimit (n - cap) cap := by
  unfold pageLimit
  have hsub : n - cap + cap - 1 = n - 1 := by omega
  rw [hsub]
  have hn1 : n + cap - 1 = (n - 1) + cap := by omega
  rw [hn1]
  have hdiv := Nat.add_mul_div_right (n - 1) 1 hcap
  simpa [Nat.add_comm, Nat.add_left_comm, Nat.add_assoc, Nat.one_mul] using hdiv

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_e067ad7294
