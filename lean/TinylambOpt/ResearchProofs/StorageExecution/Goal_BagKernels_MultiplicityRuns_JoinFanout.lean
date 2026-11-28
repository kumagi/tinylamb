import TinylambOpt.ResearchProofs.SharedPairs.Pair_12aff14326
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `MultiplicityRuns.JoinFanout` — Evaluate band join count from the two weighted
  supports.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_JoinFanout
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12aff14326.V1 (bool_sum_filter length_pairs not_mem_erase_self_of_nodup perm_erase_of_mem perm_of_nodup_mem_iff sum_bool_toNat_filter sum_perm)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.MultiplicityRuns

private theorem nodup_eraseDups : ∀ l : List Nat, l.eraseDups.Nodup
  | [] => by rw [List.eraseDups, List.eraseDupsBy_nil]; exact .nil
  | a :: as => by
      rw [List.eraseDups_cons, List.nodup_cons]
      constructor
      · intro hm
        rw [List.mem_eraseDups] at hm
        rw [List.mem_filter] at hm
        have hbad : (!a == a) = true := hm.2
        simp at hbad
      · exact nodup_eraseDups (as.filter (fun b => !b == a))
termination_by l => l.length
decreasing_by
  exact Nat.lt_succ_of_le (List.length_filter_le _ _)





private theorem eraseDups_cons_mem_sum (ks : List Nat) (x : Nat) (hx : x ∈ ks) (G : Nat → Nat) :
    (ks.eraseDups.map G).sum =
      G x + (((ks.filter (fun b => !b == x)).eraseDups.map G).sum) := by
  have hp : ks.eraseDups.Perm (x :: (ks.filter (fun b => !b == x)).eraseDups) := by
    apply perm_of_nodup_mem_iff ks.eraseDups.length
    · omega
    · exact nodup_eraseDups ks
    · rw [List.nodup_cons]
      constructor
      · intro hm
        rw [List.mem_eraseDups] at hm
        rw [List.mem_filter] at hm
        have hbad : (!x == x) = true := hm.2
        simp at hbad
      · exact nodup_eraseDups _
    · intro k
      simp only [List.mem_cons, List.mem_eraseDups, List.mem_filter]
      constructor
      · intro hk
        by_cases hkx : k == x
        · exact Or.inl (eq_of_beq hkx)
        · exact Or.inr ⟨hk, by simpa using hkx⟩
      · intro hk
        rcases hk with hkx | hk
        · subst k
          exact hx
        · exact hk.1
  have hs := sum_perm (hp.map G)
  simpa using hs

private theorem mass_cons (x n k : Nat) (rs : List (Nat × Nat)) :
    bag.mass ((x, n) :: rs) k = (if k == x then n else 0) + bag.mass rs k := by
  by_cases h : k == x
  · have hkx : k = x := eq_of_beq h
    subst k
    simp [bag]
  · have hkx : k ≠ x := by
      intro h'
      apply h
      simp [h']
    simp [bag, h, hkx, beq_eq_false_iff_ne, Ne.symm hkx]

private theorem mass_zero_of_not_mem (rs : List (Nat × Nat)) {x : Nat}
    (hx : x ∉ rs.map Prod.fst) : bag.mass rs x = 0 := by
  induction rs with
  | nil => simp [bag]
  | cons p rs ih =>
      rcases p with ⟨y, m⟩
      have hyx : y ≠ x := by
        intro h
        subst h
        exact hx (by simp)
      have hyx' : (y == x) = false := by simp [hyx]
      have hxrs : x ∉ rs.map Prod.fst := by
        intro h
        exact hx (by simp [h])
      have hfilter : List.filter (fun r => r.fst == x) ((y, m) :: rs) =
          List.filter (fun r => r.fst == x) rs := by
        simp [hyx']
      change bag.mass ((y, m) :: rs) x = 0
      rw [bag]
      simp [hfilter]
      change bag.mass rs x = 0
      exact ih hxrs

private theorem weighted_runs (rs : List (Nat × Nat)) (f : Nat → Nat) :
    weighted bag rs f = (rs.map (fun p => p.2 * f p.1)).sum := by
  induction rs with
  | nil => simp [weighted, bag]
  | cons p rs ih =>
      rcases p with ⟨x, n⟩
      let ks := rs.map Prod.fst
      let G := fun k => bag.mass rs k * f k
      have hweighted : weighted bag rs f = (ks.eraseDups.map G).sum := by
        simp [weighted, bag, ks, G]
      have hcons_mass : ∀ k, bag.mass ((x, n) :: rs) k =
          (if k == x then n else 0) + bag.mass rs k := fun k => mass_cons x n k rs
      have hte_mass : ∀ k ∈ (ks.filter (fun b => !b == x)), bag.mass ((x, n) :: rs) k = bag.mass rs k := by
        intro k hk
        rw [hcons_mass]
        rw [List.mem_filter] at hk
        have hkx : k ≠ x := by
          intro h
          subst k
          simp at hk
        simp [hkx]
      have hte_map : (((ks.filter (fun b => !b == x)).eraseDups.map
          (fun k => bag.mass ((x, n) :: rs) k * f k)).sum) =
          (((ks.filter (fun b => !b == x)).eraseDups.map G).sum) := by
        congr 1
        apply List.map_congr_left
        intro k hk
        rw [List.mem_eraseDups] at hk
        rw [hte_mass k hk]
      change (((x :: ks).eraseDups.map
          (fun k => bag.mass ((x, n) :: rs) k * f k)).sum) =
        (n * f x + (rs.map (fun p => p.2 * f p.1)).sum)
      rw [List.eraseDups_cons]
      simp only [List.map_cons, List.sum_cons]
      rw [hcons_mass x, hte_map]
      simp only [beq_self_eq_true, ↓reduceIte]
      by_cases hx : x ∈ ks
      · have hsum := eraseDups_cons_mem_sum ks x hx G
        have hsum' :
            bag.mass rs x * f x +
                (List.map G (List.filter (fun b => !b == x) ks).eraseDups).sum =
              (List.map G ks.eraseDups).sum := by
          simpa [G] using hsum.symm
        rw [Nat.add_mul, Nat.add_assoc, hsum', ← hweighted, ih]
      · have hfilter : ks.filter (fun b => !b == x) = ks := by
          apply List.filter_eq_self.mpr
          intro b hb
          have hbx : b ≠ x := by
            intro h
            subst b
            exact hx hb
          simp [hbx]
        have hmassx : bag.mass rs x = 0 := mass_zero_of_not_mem rs (by simpa [ks] using hx)
        rw [hfilter, hmassx]
        simp
        rw [← hweighted, ih]

private theorem sum_replicate (n v : Nat) : (List.replicate n v).sum = n * v := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.replicate_succ, List.sum_cons, ih, Nat.succ_mul, Nat.add_comm]

private theorem weighted_flat (rs : List (Nat × Nat)) (f : Nat → Nat) :
    weighted bag rs f = ((bag.expand rs).map f).sum := by
  rw [weighted_runs]
  induction rs with
  | nil => simp [bag]
  | cons p rs ih =>
      rcases p with ⟨x, n⟩
      simp [bag, List.map_append, List.sum_append, List.map_replicate, sum_replicate, ih]




theorem sound_JoinFanout : JoinFanout.Goal := by
  intro a c s
  let P : Nat → Nat → Bool := fun x y => x ≤ y && y ≤ x + s
  have hleft :
      weighted bag a (fun x => weighted bag c (fun y => (decide (x ≤ y ∧ y ≤ x + s)).toNat)) =
        ((bag.expand a).map (fun x =>
          (((bag.expand c).filter (P x)).map (fun y => (P x y).toNat)).sum)).sum := by
    rw [weighted_flat]
    congr 1
    apply List.map_congr_left
    intro x hx
    rw [weighted_flat]
    have hinner :
        ((bag.expand c).map (fun y => (decide (x ≤ y ∧ y ≤ x + s)).toNat)).sum =
          ((bag.expand c).map (fun y => (P x y).toNat)).sum := by
      simp [P]
    rw [hinner]
    exact sum_bool_toNat_filter (bag.expand c) (P x)
  rw [hleft, length_pairs]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_JoinFanout
