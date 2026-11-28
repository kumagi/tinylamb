import TinylambOpt.ResearchProofs.SharedPairs.Pair_317719705e
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2ba23399dc
open TinylambOpt.ResearchProofs.SharedPairs.Pair_317719705e.V1 (common_le)
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
def F (k L : Nat) : Nat := ubytes k + ubytes (L - k) + (L - k)

theorem width_mono {u v : Nat} (h : u ≤ v) : width u ≤ width v := by
  show (if u == 0 then 0 else u.log2 + 1) ≤ (if v == 0 then 0 else v.log2 + 1)
  by_cases hu : u = 0
  · subst hu
    rw [if_pos (by simp)]
    exact Nat.zero_le _
  · have hv : ¬ (v = 0) := by
      intro heq
      subst heq
      exact hu (Nat.le_zero.mp h)
    rw [if_neg (by simpa using hu), if_neg (by simpa using hv)]
    have hl : u.log2 ≤ v.log2 :=
      (Nat.le_log2 (by simpa using hv)).mpr (Nat.le_trans (Nat.log2_self_le (by simpa using hu)) h)
    omega

theorem width_succ_le (n : Nat) : width (n + 1) ≤ width n + 1 := by
  show (if n + 1 == 0 then 0 else (n + 1).log2 + 1) ≤ (if n == 0 then 0 else n.log2 + 1) + 1
  rw [if_neg (by simpa using Nat.succ_ne_zero n)]
  by_cases hn : n = 0
  · subst hn
    rw [if_pos (by simp)]
    decide
  · rw [if_neg (by simpa using hn)]
    have h1 : n < 2 ^ n.log2 * 2 := by
      have h := Nat.lt_log2_self (n := n)
      rw [Nat.pow_succ] at h
      exact h
    have hlg : (n + 1).log2 < n.log2 + 2 :=
      (Nat.log2_lt (by omega)).mpr (by
        have h2 : 2 ^ (n.log2 + 2) = 2 ^ n.log2 * 4 := by
          rw [show n.log2 + 2 = n.log2 + 1 + 1 from by omega, Nat.pow_succ, Nat.pow_succ]
          omega
        omega)
    omega

theorem ubytes_mono {u v : Nat} (h : u ≤ v) : ubytes u ≤ ubytes v := by
  unfold ubytes
  have hw := width_mono h
  have hd : (width u + 6) / 7 ≤ (width v + 6) / 7 :=
    Nat.div_le_div_right (Nat.add_le_add_right hw 6)
  omega

theorem ubytes_succ (n : Nat) : ubytes (n + 1) ≤ ubytes n + 1 := by
  unfold ubytes
  have hw := width_succ_le n
  omega

theorem F_step {k L : Nat} (h : k < L) : F (k + 1) L ≤ F k L := by
  show ubytes (k + 1) + ubytes (L - (k + 1)) + (L - (k + 1))
       ≤ ubytes k + ubytes (L - k) + (L - k)
  have h1 := ubytes_succ k
  have h2 := ubytes_mono (show L - (k + 1) ≤ L - k from by omega)
  omega

theorem F_anti (L : Nat) :
    ∀ (B : Nat), ∀ (A : Nat), A ≤ B → B ≤ L → F B L ≤ F A L := by
  intro B
  induction B with
  | zero =>
      intro A hAB _
      have : A = 0 := by omega
      subst this
      exact Nat.le_refl _
  | succ B' ih =>
      intro A hAB hBL
      rcases Nat.lt_or_ge A (B' + 1) with h | h
      · have hstep : F (B' + 1) L ≤ F B' L := F_step (by omega)
        have htail := ih A (by omega) (by omega)
        omega
      · have : A = B' + 1 := by omega
        subst this
        exact Nat.le_refl _

theorem cost_eq (prev s : Symbol) :
    cost prev s = F (common prev s) s.length := by
  show ubytes (common prev s) + ubytes (s.drop (common prev s)).length
         + (s.drop (common prev s)).length
       = _
  rw [List.length_drop]
  rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2ba23399dc
