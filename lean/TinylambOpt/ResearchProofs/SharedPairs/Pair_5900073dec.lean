
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5900073dec

namespace V1
theorem nodup_eraseDups (l : List Int) : l.eraseDups.Nodup := by
  let P : Nat → Prop := fun n => ∀ l : List Int, l.length = n → l.eraseDups.Nodup
  have h : ∀ n, P n := fun n => Nat.strongRecOn n (fun n ih l hl => by
    cases l with
    | nil => simp
    | cons a as =>
        rw [List.eraseDups_cons]
        refine List.nodup_cons.mpr ⟨?_, ?_⟩
        · intro hm
          have hma : a ∈ as.filter (fun b => ! b == a) := (List.mem_eraseDups).mp hm
          have hf := (List.mem_filter.mp hma).2
          simp at hf
        · apply ih (as.filter (fun b => ! b == a)).length
          · have hl' : as.length + 1 = n := by simpa using hl
            have : as.length < n := by omega
            exact Nat.lt_of_le_of_lt (List.length_filter_le _ _) this
          · rfl)
  exact h l.length l rfl

theorem nodup_length_eq_of_mem_iff {α : Type} [BEq α] [LawfulBEq α] :
    ∀ {l₁ : List α}, l₁.Nodup → ∀ l₂ : List α, l₂.Nodup →
      (∀ a, a ∈ l₁ ↔ a ∈ l₂) → l₁.length = l₂.length := by
  intro l₁ d₁
  induction l₁ with
  | nil =>
      intro l₂ d₂ h
      cases l₂ with
      | nil => rfl
      | cons b bs => exact absurd ((h b).mpr List.mem_cons_self) List.not_mem_nil
  | cons a r ih =>
      intro l₂ d₂ h
      obtain ⟨hna, hnd⟩ := List.nodup_cons.mp d₁
      have ha : a ∈ l₂ := (h a).mp (@List.mem_cons_self _ a r)
      have hd : (l₂.erase a).Nodup := d₂.erase a
      have hiff : ∀ c, c ∈ r ↔ c ∈ l₂.erase a := by
        intro c
        rw [List.Nodup.mem_erase_iff d₂]
        constructor
        · intro hr
          exact ⟨fun hca => hna (hca ▸ hr), (h c).mp (List.mem_cons_of_mem a hr)⟩
        · rintro ⟨hca, hc⟩
          rcases List.mem_cons.mp ((h c).mpr hc) with rfl | hr
          · exact absurd rfl hca
          · exact hr
      have hpos : 0 < l₂.length := by
        cases l₂ with
        | nil => exact absurd ha List.not_mem_nil
        | cons b bs => exact Nat.succ_pos _
      have hlen : (l₂.erase a).length + 1 = l₂.length := by
        rw [List.length_erase_of_mem ha]
        exact Nat.sub_add_cancel (Nat.succ_le_of_lt hpos)
      rw [List.length_cons, ih hnd (l₂.erase a) hd hiff, hlen]

theorem increasing_eq_of_mem_iff {l₁ l₂ : List Nat}
    (h₁ : l₁.Pairwise (· < ·)) (h₂ : l₂.Pairwise (· < ·))
    (hmem : ∀ q, q ∈ l₁ ↔ q ∈ l₂) : l₁ = l₂ := by
  revert l₂
  induction l₁ with
  | nil =>
      intro l₂ h₂ hmem
      cases l₂ with
      | nil => rfl
      | cons b bs => exact absurd ((hmem b).mpr List.mem_cons_self) List.not_mem_nil
  | cons a r ih =>
      intro l₂ h₂ hmem
      obtain ⟨haft, hrinc⟩ := List.pairwise_cons.mp h₁
      cases l₂ with
      | nil => exact absurd ((hmem a).mp List.mem_cons_self) List.not_mem_nil
      | cons b bs =>
          obtain ⟨hbft, hbinc⟩ := List.pairwise_cons.mp h₂
          have hba : b = a := by
            by_cases hba' : b = a
            · exact hba'
            · exfalso
              rcases Nat.lt_trichotomy b a with hlt | heq | hgt
              · have hbmem : b ∈ a :: r := (hmem b).mpr List.mem_cons_self
                rcases List.mem_cons.mp hbmem with hba'' | hbr
                · exact hba' hba''
                · have hab := haft b hbr
                  omega
              · exact hba' heq
              · have hamem : a ∈ b :: bs := (hmem a).mp List.mem_cons_self
                rcases List.mem_cons.mp hamem with hab' | hbs
                · exact hba' hab'.symm
                · have hbb := hbft a hbs
                  omega
          subst b
          have hmem' : ∀ q, q ∈ r ↔ q ∈ bs := by
            intro q
            have hq : (q = a ∨ q ∈ r) ↔ (q = a ∨ q ∈ bs) := by
              simpa [List.mem_cons] using hmem q
            constructor
            · intro hqr
              have hne : q ≠ a := by
                intro hqa
                subst q
                exact Nat.lt_irrefl a (haft a hqr)
              rcases (hq.mp (Or.inr hqr)) with hqa | hqs
              · exact absurd hqa hne
              · exact hqs
            · intro hqs
              have hne : q ≠ a := by
                intro hqa
                subst q
                exact Nat.lt_irrefl a (hbft a hqs)
              rcases (hq.mpr (Or.inr hqs)) with hqa | hqr
              · exact absurd hqa hne
              · exact hqr
          have htail : r = bs := ih hrinc hbinc hmem'
          rw [htail]

theorem eraseDups_cons_length (ys : List Int) (x : Int) :
    (x :: ys).eraseDups.length = ys.eraseDups.length + (if x ∈ ys then 0 else 1) := by
  by_cases hxy : x ∈ ys
  · have hlen := nodup_length_eq_of_mem_iff (nodup_eraseDups (x :: ys)) ys.eraseDups
      (nodup_eraseDups ys) (fun z => by
        constructor
        · intro hz
          rcases List.mem_cons.mp ((List.mem_eraseDups).mp hz) with rfl | hzys
          · exact (List.mem_eraseDups).mpr hxy
          · exact (List.mem_eraseDups).mpr hzys
        · intro hz
          apply (List.mem_eraseDups).mpr
          exact List.mem_cons.mpr (Or.inr ((List.mem_eraseDups).mp hz)))
    rw [hlen, if_pos hxy, Nat.add_zero]
  · have hnody : (x :: ys.eraseDups).Nodup := by
      refine List.nodup_cons.mpr ⟨?_, nodup_eraseDups ys⟩
      intro hm
      exact hxy ((List.mem_eraseDups).mp hm)
    have hlen := nodup_length_eq_of_mem_iff (nodup_eraseDups (x :: ys)) (x :: ys.eraseDups) hnody
      (fun z => by
        constructor
        · intro hz
          have hz' : z = x ∨ z ∈ ys := List.mem_cons.mp ((List.mem_eraseDups).mp hz)
          rcases hz' with rfl | hzys
          · exact List.mem_cons_self
          · exact List.mem_cons.mpr (Or.inr ((List.mem_eraseDups).mpr hzys))
        · intro hz
          apply (List.mem_eraseDups).mpr
          rcases List.mem_cons.mp hz with rfl | hzys
          · exact List.mem_cons_self
          · exact List.mem_cons.mpr (Or.inr ((List.mem_eraseDups).mp hzys)))
    rw [hlen, List.length_cons, if_neg hxy]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5900073dec
