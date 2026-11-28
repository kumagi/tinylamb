import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_3102006b20
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle

namespace V1
theorem rotation_mod_iff (m s k i : Nat) (hk : k ≤ m) (hi : i < m + 1) :
    (s + i) % (m + 1) = k ↔
      (k + (m + 1) - s % (m + 1)) % (m + 1) = i := by
  have hm : 0 < m + 1 := by omega
  have hklt : k < m + 1 := by omega
  have hs : s % (m + 1) < m + 1 := Nat.mod_lt _ hm
  have hsi : (s + i) % (m + 1) = (s % (m + 1) + i) % (m + 1) := by
    calc
      (s + i) % (m + 1) = (s % (m + 1) + i % (m + 1)) % (m + 1) :=
        Nat.add_mod s i (m + 1)
      _ = (s % (m + 1) + i) % (m + 1) := by rw [Nat.mod_eq_of_lt hi]
  constructor
  · intro h
    have hEq : (s % (m + 1) + i) % (m + 1) = k := by
      rw [hsi] at h
      exact h
    by_cases hlt : s % (m + 1) + i < m + 1
    · have hk_eq : s % (m + 1) + i = k := by
        simpa [Nat.mod_eq_of_lt hlt] using hEq
      have hsub : k + (m + 1) - s % (m + 1) = i + (m + 1) := by omega
      rw [hsub]
      calc
        (i + (m + 1)) % (m + 1) =
            (i % (m + 1) + (m + 1) % (m + 1)) % (m + 1) :=
          Nat.add_mod i (m + 1) (m + 1)
        _ = i := by simp [Nat.mod_eq_of_lt hi]
    · have hge : m + 1 ≤ s % (m + 1) + i := by omega
      have hmod_eq : (s % (m + 1) + i) % (m + 1) =
          s % (m + 1) + i - (m + 1) := by
        rw [Nat.mod_eq_sub_mod hge]
        exact Nat.mod_eq_of_lt (by omega)
      have hk_eq : s % (m + 1) + i - (m + 1) = k := by
        simpa [hmod_eq] using hEq
      have hsub : k + (m + 1) - s % (m + 1) = i := by omega
      rw [hsub]
      exact Nat.mod_eq_of_lt hi
  · intro hd
    by_cases hle : s % (m + 1) ≤ k
    · have hge : m + 1 ≤ k + (m + 1) - s % (m + 1) := by omega
      have hmod_eq : (k + (m + 1) - s % (m + 1)) % (m + 1) =
          k - s % (m + 1) := by
        rw [Nat.mod_eq_sub_mod hge]
        have hsub : k + (m + 1) - s % (m + 1) - (m + 1) = k - s % (m + 1) := by omega
        rw [hsub]
        exact Nat.mod_eq_of_lt (by omega)
      have hki : k - s % (m + 1) = i := by simpa [hmod_eq] using hd
      have hk_eq : k = s % (m + 1) + i := by omega
      have hsumlt : s % (m + 1) + i < m + 1 := by omega
      rw [hsi, hk_eq, Nat.mod_eq_of_lt hsumlt]
    · have hlt : k + (m + 1) - s % (m + 1) < m + 1 := by omega
      have hsum_eq : s % (m + 1) + i = k + (m + 1) := by
        have : k + (m + 1) - s % (m + 1) = i := by
          simpa [Nat.mod_eq_of_lt hlt] using hd
        omega
      have hge : m + 1 ≤ s % (m + 1) + i := by omega
      have hmod_eq : (s % (m + 1) + i) % (m + 1) =
          s % (m + 1) + i - (m + 1) := by
        rw [Nat.mod_eq_sub_mod hge]
        exact Nat.mod_eq_of_lt (by omega)
      rw [hsi, hmod_eq]
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_3102006b20
