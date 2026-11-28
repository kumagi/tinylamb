import TinylambOpt.ResearchProofs.SharedPairs.Pair_da82055179
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_853dfc7c37
open TinylambOpt.ResearchProofs.SharedPairs.Pair_da82055179.V1 (foldl_max nodup_perm)
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem peak_nil : peak [] = 0 := rfl

theorem peak_eq_foldl (l : List Nat) : peak l = l.foldl max 0 := by
  cases l with
  | nil => rfl
  | cons y m =>
      show (y :: m).max?.getD 0 = m.foldl max (Nat.max 0 y)
      rw [List.max?_cons']
      simp [Nat.zero_max]

theorem peak_cons (a : Nat) (l : List Nat) : peak (a :: l) = max a (peak l) := by
  have h1 : peak (a :: l) = l.foldl max a := rfl
  rw [h1, peak_eq_foldl]
  exact foldl_max a l

theorem peak_le (l : List Nat) (M : Nat) (h : ∀ x ∈ l, x ≤ M) : peak l ≤ M := by
  induction l with
  | nil => rw [peak_nil]; omega
  | cons a as ih =>
      rw [peak_cons]
      refine Nat.max_le.mpr ⟨h a (by simp), ih ?_⟩
      intro x hx
      exact h x (by simp [hx])

theorem le_peak (l : List Nat) (M : Nat) (h : M ∈ l) : M ≤ peak l := by
  induction l with
  | nil => cases h
  | cons a as ih =>
      rw [peak_cons]
      cases h with
      | head as => exact Nat.le_max_left _ _
      | tail b hm => exact Nat.le_trans (ih hm) (Nat.le_max_right _ _)

theorem peak_ids (d xs : List Symbol) (hd : d.Nodup)
    (hsd : ∀ x ∈ d, x ∈ xs) (hxd : ∀ x ∈ xs, x ∈ d) :
    peak (ids d xs) = d.length - 1 := by
  have hup : ∀ v ∈ ids d xs, v ≤ d.length - 1 := by
    intro v hv
    obtain ⟨x, hxm, rfl⟩ := List.mem_map.mp hv
    have hmem : x ∈ d := hxd x hxm
    have hlt : d.idxOf x < d.length := List.idxOf_lt_length_of_mem hmem
    omega
  have hle := peak_le (ids d xs) (d.length - 1) hup
  have hge : d.length - 1 ≤ peak (ids d xs) := by
    by_cases hz : d = []
    · subst hz
      have hxs : xs = [] :=
        List.eq_nil_iff_forall_not_mem.mpr
          (by intro x hx; exact absurd (hxd x hx) (by simp))
      subst xs
      simp [peak_nil]
    · cases d with
      | nil => exact absurd rfl hz
      | cons y m =>
          have hlt : m.length < (y :: m).length := by simp
          have hidx :
              (y :: m).idxOf ((y :: m)[m.length]'hlt) = m.length :=
            hd.idxOf_getElem m.length hlt
          have hmem : (y :: m)[m.length]'hlt ∈ (y :: m) := List.mem_of_getElem rfl
          have hinx : (y :: m)[m.length]'hlt ∈ xs := hsd _ hmem
          have hin : m.length ∈ ids (y :: m) xs := by
            show m.length ∈ xs.map (fun a => (y :: m).idxOf a)
            exact List.mem_map.mpr ⟨_, hinx, hidx⟩
          rw [show (y :: m).length - 1 = m.length from by simp]
          exact le_peak _ _ hin
  exact Nat.le_antisymm hle hge

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_853dfc7c37
