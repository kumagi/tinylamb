import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7b50106d84
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem parts_sum_length (xs : List Nat) : ∀ ps, ps ∈ parts xs → xs.length = (ps.map List.length).sum := by
  induction xs with
  | nil =>
      intro ps h
      simp [parts] at h
      subst ps
      simp
  | cons x xs ih =>
      intro ps h
      simp only [parts, List.mem_flatMap] at h
      rcases h with ⟨qs, hqs, hmem⟩
      have hsum := ih qs hqs
      cases qs with
      | nil =>
          simp at hmem
          subst ps
          simp [hsum]
      | cons a rest =>
          simp at hmem
          rcases hmem with hps | hps
          · subst ps
            simp [hsum] <;> omega
          · subst ps
            simp [hsum] <;> omega

theorem mod_succ_of_lt (n cap : Nat) (hcap : 0 < cap) (hnpos : 0 < n)
    (h : (n - 1) % cap + 1 < cap) : n % cap = (n - 1) % cap + 1 := by
  have hn : n - 1 + 1 = n := Nat.sub_add_cancel (by omega)
  have hc1 : 1 < cap := by omega
  calc
    n % cap = ((n - 1) + 1) % cap := by rw [hn]
    _ = ((n - 1) % cap + 1 % cap) % cap := Nat.add_mod _ _ _
    _ = ((n - 1) % cap + 1) % cap := by rw [Nat.mod_eq_of_lt hc1]
    _ = (n - 1) % cap + 1 := Nat.mod_eq_of_lt h

theorem mod_zero_of_pred (n cap : Nat) (hcap : 0 < cap) (hn : 0 < n)
    (h : (n - 1) % cap + 1 = cap) : n % cap = 0 := by
  by_cases hc1 : cap = 1
  · subst cap
    exact Nat.mod_one n
  · have hc1' : 1 < cap := by omega
    have hn' : n - 1 + 1 = n := Nat.sub_add_cancel (by omega)
    have hp : (n - 1) % cap = cap - 1 := by omega
    calc
      n % cap = ((n - 1) + 1) % cap := by rw [hn']
      _ = ((n - 1) % cap + 1 % cap) % cap := Nat.add_mod _ _ _
      _ = ((cap - 1) + 1) % cap := by rw [hp, Nat.mod_eq_of_lt hc1']
      _ = cap % cap := by rw [Nat.sub_add_cancel (by omega)]
      _ = 0 := Nat.mod_self cap

theorem pageLimit_succ_of_mod (n cap : Nat) (hcap : 0 < cap) (hmod : n % cap = 0) :
    pageLimit (n + 1) cap = pageLimit n cap + 1 := by
  have hdiv : cap * (n / cap) = n := by
    have h := Nat.div_add_mod n cap
    omega
  have hdiv' : (n / cap) * cap = n := by rw [Nat.mul_comm, hdiv]
  have h1 : (n + cap - 1) / cap = n / cap := by
    apply Nat.div_eq_of_lt_le
    · omega
    · rw [Nat.succ_mul, hdiv']
      omega
  have h2 : (n + 1 + cap - 1) / cap = n / cap + 1 := by
    apply Nat.div_eq_of_lt_le
    · rw [Nat.succ_mul, hdiv']
      omega
    · rw [Nat.succ_mul, Nat.succ_mul, hdiv']
      omega
  unfold pageLimit
  rw [h1, h2]

theorem exists_good (cap : Nat) (hcap : 0 < cap) :
    ∀ xs, ∃ ps ∈ parts xs,
      (∀ p ∈ ps, p.length ≤ cap) ∧
      ps.length ≤ pageLimit xs.length cap ∧
      (xs ≠ [] → (ps.head?.getD []).length = (xs.length - 1) % cap + 1) := by
  intro xs
  induction xs with
  | nil =>
      refine ⟨[], ?_, ?_, ?_, ?_⟩
      · simp [parts]
      · simp
      · simp [pageLimit]
      · intro h
        contradiction
  | cons x xs ih =>
      by_cases hxs : xs = []
      · subst xs
        refine ⟨[[x]], ?_, ?_, ?_, ?_⟩
        · simp [parts]
        · intro p hp
          simp only [List.mem_singleton] at hp
          subst p
          exact hcap
        · simp [pageLimit, Nat.div_self hcap]
        · intro _
          simp
      · rcases ih with ⟨ps, hpsmem, hpsle, hpscnt, hpshead⟩
        have hhead := hpshead hxs
        cases ps with
        | nil =>
            have hsum := parts_sum_length xs [] hpsmem
            have hsum0 : xs.length = 0 := by simpa using hsum
            have hxn : 0 < xs.length := List.length_pos_iff.mpr hxs
            exfalso
            omega
        | cons a rest =>
            simp only [List.length_cons] at hpscnt
            have hxn : 0 < xs.length := List.length_pos_iff.mpr hxs
            have hflen : a.length = (xs.length - 1) % cap + 1 := by simpa using hhead
            by_cases hfull : a.length = cap
            · have hmod : xs.length % cap = 0 :=
                mod_zero_of_pred xs.length cap hcap hxn (by omega)
              have hstep := pageLimit_succ_of_mod xs.length cap hcap hmod
              refine ⟨[x] :: a :: rest, ?_, ?_, ?_, ?_⟩
              · simp only [parts, List.mem_flatMap]
                refine ⟨a :: rest, hpsmem, ?_⟩
                simp
              · intro p hp
                simp only [List.mem_cons] at hp
                rcases hp with rfl | hp
                · exact hcap
                · exact hpsle p (by simp [hp])
              · simp only [List.length_cons]
                omega
              · intro _
                simp [hmod]
            · have hale : a.length ≤ cap := hpsle a (by simp)
              have hlt : a.length < cap := by omega
              refine ⟨(x :: a) :: rest, ?_, ?_, ?_, ?_⟩
              · simp only [parts, List.mem_flatMap]
                refine ⟨a :: rest, hpsmem, ?_⟩
                simp
              · intro p hp
                simp only [List.mem_cons] at hp
                rcases hp with rfl | hp
                · simp only [List.length_cons]
                  omega
                · exact hpsle p (by simp [hp])
              · simp only [List.length_cons]
                have hmono : pageLimit xs.length cap ≤ pageLimit (xs.length + 1) cap := by
                  unfold pageLimit
                  exact Nat.div_le_div_right (by omega)
                omega
              · intro _
                simp
                have hmod := mod_succ_of_lt xs.length cap hcap hxn (by omega)
                omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7b50106d84
