
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_72276bbb1e

namespace V1
theorem foldl_add : ∀ (ys : List Nat) (s : Nat), ys.foldl (·+·) s = s + ys.sum := by
  intro ys
  induction ys with
  | nil => intro s; simp
  | cons y ys ih =>
    intro s
    simp only [List.foldl_cons, List.sum_cons]
    rw [ih (s + y)]
    omega

theorem scanl_prefix (ys : List Nat) (s i : Nat) (hi : i ≤ ys.length) :
    (ys.scanl (·+·) s)[i]? = some (s + (ys.take i).sum) := by
  rw [List.getElem?_scanl, if_pos hi, foldl_add]

theorem scanl_bound : ∀ (ys : List Nat) (s v : Nat),
    v ∈ ys.scanl (·+·) s → s ≤ v := by
  intro ys
  induction ys with
  | nil =>
    intro s v hv
    simp at hv
    omega
  | cons y ys ih =>
    intro s v hv
    simp only [List.scanl_cons, List.mem_cons] at hv
    rcases hv with hv | hv
    · omega
    · have h1 : s + y ≤ v := ih (s + y) v hv
      omega

theorem scanl_pairwise : ∀ (ys : List Nat) (s : Nat),
    (ys.scanl (·+·) s).Pairwise (· ≤ ·) := by
  intro ys
  induction ys with
  | nil => intro s; simp [List.scanl]
  | cons y ys ih =>
    intro s
    rw [List.scanl_cons]
    constructor
    · intro v hv
      exact Nat.le_trans (by omega : s ≤ s + y) (scanl_bound ys (s + y) v hv)
    · exact ih (s + y)

theorem findIdx_spec : ∀ (l : List Nat) (g : Nat),
    (∀ j, j < l.findIdx (fun v => decide (g < v)) →
      match l[j]? with | some v => v ≤ g | none => True) ∧
    (l.findIdx (fun v => decide (g < v)) < l.length →
      g < l[l.findIdx (fun v => decide (g < v))]!) := by
  intro l
  induction l with
  | nil =>
    intro g
    simp [List.findIdx]
  | cons a t ih =>
    intro g
    by_cases hg : g < a
    · have hf : (a :: t).findIdx (fun v => decide (g < v)) = 0 := by
        simp [List.findIdx_cons, hg]
      constructor
      · intro j hj
        omega
      · intro hlen
        simpa [hf] using hg
    · have hga : a ≤ g := by omega
      have hf : (a :: t).findIdx (fun v => decide (g < v)) =
          t.findIdx (fun v => decide (g < v)) + 1 := by
        simp [List.findIdx_cons, hg]
      constructor
      · intro j hj
        cases j with
        | zero => simp [hga]
        | succ j =>
          have hj' : j < t.findIdx (fun v => decide (g < v)) := by omega
          have hs := (ih g).1 j hj'
          simpa [List.getElem?_cons_succ] using hs
      · intro hlen
        have hlt : t.findIdx (fun v => decide (g < v)) < t.length := by
          simp only [List.length_cons] at hlen
          omega
        have hs := (ih g).2 hlt
        simpa [hf, List.getElem_cons_succ] using hs

theorem findIdx_mono : ∀ (l : List Nat), l.Pairwise (· ≤ ·) →
    ∀ {g g' : Nat}, g' ≤ g →
      l.findIdx (fun v => decide (g' < v)) ≤ l.findIdx (fun v => decide (g < v)) := by
  intro l hp
  induction l with
  | nil =>
    intro g g' hle
    change 0 ≤ 0
    omega
  | cons a t ih =>
    intro g g' hle
    have htail : t.Pairwise (· ≤ ·) := (List.pairwise_cons.mp hp).2
    by_cases hg' : g' < a
    · have hf : (a :: t).findIdx (fun v => decide (g' < v)) = 0 := by
        simp [List.findIdx_cons, hg']
      omega
    · have hga' : a ≤ g' := by omega
      have hga : a ≤ g := by omega
      have hgfalse : ¬ g < a := by omega
      have hf' : (a :: t).findIdx (fun v => decide (g' < v)) =
          t.findIdx (fun v => decide (g' < v)) + 1 := by
        simp [List.findIdx_cons, hg']
      have hf : (a :: t).findIdx (fun v => decide (g < v)) =
          t.findIdx (fun v => decide (g < v)) + 1 := by
        simp [List.findIdx_cons, hgfalse]
      rw [hf', hf]
      exact Nat.add_le_add_right (ih htail hle) 1

theorem range_pairwise : ∀ n : Nat, (List.range n).Pairwise (· < ·) := by
  intro n
  induction n with
  | zero => exact List.Pairwise.nil
  | succ n ih =>
    rw [List.range_succ]
    rw [List.pairwise_append]
    refine ⟨ih, ?_, ?_⟩
    · simp [List.Pairwise]
    · intro a ha b hb
      simp at hb
      simpa [hb] using (List.mem_range.mp ha)

theorem pairwise_filter_le {α : Type} (L : List α) (p : α → Bool) (f : α → Nat) :
    L.Pairwise (fun a b => f a ≤ f b) →
    ((L.filter p).map f).Pairwise (· ≤ ·) := by
  intro h
  exact (h.filter p).map f (by intro a b hab; exact hab)


theorem pairwise_ext {L₁ L₂ : List Nat}
    (h₁ : L₁.Pairwise (· < ·)) (h₂ : L₂.Pairwise (· < ·))
    (hm : ∀ i, i ∈ L₁ ↔ i ∈ L₂) : L₁ = L₂ := by
  induction L₁ generalizing L₂ with
  | nil =>
    cases L₂ with
    | nil => rfl
    | cons b t =>
      have hb : b ∈ ([] : List Nat) := (hm b).2 (by simp)
      simp at hb
  | cons a t ih =>
    have ht : t.Pairwise (· < ·) := (List.pairwise_cons.mp h₁).2
    have hmin₁ : ∀ i ∈ t, a < i := (List.pairwise_cons.mp h₁).1
    have ha₂ : a ∈ L₂ := (hm a).1 (by simp)
    cases L₂ with
    | nil => simp at ha₂
    | cons b u =>
      have hbu : u.Pairwise (· < ·) := (List.pairwise_cons.mp h₂).2
      have hmin₂ : ∀ i ∈ u, b < i := (List.pairwise_cons.mp h₂).1
      by_cases hba : b = a
      · subst b
        have hm' : ∀ i, i ∈ t ↔ i ∈ u := by
          intro i
          constructor
          · intro hi
            have hia : i ≠ a := by
              intro heq
              subst i
              have hh := hmin₁ a hi
              omega
            have hmem := (hm i).1 (by simp [hi])
            simp [hia] at hmem
            exact hmem
          · intro hi
            have hib : i ≠ a := by
              intro heq
              subst i
              have hh := hmin₂ a hi
              omega
            have hmem := (hm i).2 (by simp [hi])
            simp [hib] at hmem
            exact hmem
        rw [ih ht hbu hm']
      · have hab : a ≠ b := by omega
        have hbint : b ∈ t := by
          have hmem := (hm b).2 (by simp)
          simp [hba] at hmem
          exact hmem
        have hainu : a ∈ u := by
          have hmem := (hm a).1 (by simp)
          simp [hab] at hmem
          exact hmem
        have hltb : b < a := hmin₂ a hainu
        have hlta : a < b := hmin₁ b hbint
        omega

theorem findIdx_eq_of_bounds : ∀ (ends : List Nat) (g i : Nat),
    ends.Pairwise (· ≤ ·) →
    (∀ k, k < i → ∀ v', ends[k]? = some v' → v' ≤ g) →
    (∀ v', ends[i]? = some v' → g < v') →
    ends[i]? ≠ none →
    ends.findIdx (fun v => decide (g < v)) = i := by
  intro ends
  induction ends with
  | nil =>
    intro g i hp hprev hcur hne
    simp at hne
  | cons a t ih =>
    intro g i hp hprev hcur hne
    have hp' := List.pairwise_cons.mp hp
    cases i with
    | zero =>
      have hga : g < a := by simpa using hcur a
      simp [List.findIdx_cons, hga]
    | succ i =>
      have ha : a ≤ g := by
        exact hprev 0 (by omega) a (by simp)
      have hnlt : ¬ g < a := by omega
      have hf : (a :: t).findIdx (fun v => decide (g < v)) =
          t.findIdx (fun v => decide (g < v)) + 1 := by
        simp [List.findIdx_cons, hnlt]
      have hit : i < t.length := by
        by_cases hge : t.length ≤ i
        · have hnone : (a :: t)[i+1]? = none := by
            rw [List.getElem?_eq_none_iff]
            simp only [List.length_cons]
            omega
          exact False.elim (hne hnone)
        · omega
      have hprev' : ∀ k, k < i → ∀ v', t[k]? = some v' → v' ≤ g := by
        intro k hk v' hv
        have hv' : (a :: t)[k+1]? = some v' := by simpa [List.getElem?_cons_succ] using hv
        exact hprev (k+1) (by omega) v' hv'
      have hcur' : ∀ v', t[i]? = some v' → g < v' := by
        intro v' hv
        have hv' : (a :: t)[i+1]? = some v' := by simpa [List.getElem?_cons_succ] using hv
        exact hcur v' hv'
      have hne' : t[i]? ≠ none := by
        intro hnone
        have hv' : (a :: t)[i+1]? = none := by simpa [List.getElem?_cons_succ] using hnone
        exact hne hv'
      rw [hf]
      exact congrArg (fun n => n + 1) (ih g i hp'.2 hprev' hcur' hne')

theorem zipIdx_mem_of_get {α : Type} : ∀ (xs : List α) (k i : Nat) (x : α),
    k ≤ i → i < k + xs.length → xs[i - k]? = some x → (x, i) ∈ xs.zipIdx k := by
  intro xs
  induction xs with
  | nil =>
    intro k i x hlo hhi hx
    simp at hhi
    omega
  | cons a as ih =>
    intro k i x hlo hhi hx
    simp only [List.length_cons] at hhi
    by_cases hik : i = k
    · subst i
      have hx' : x = a := by simpa using hx.symm
      subst x
      simp [List.zipIdx_cons]
    · have hidx : i - k = (i - (k + 1)) + 1 := by omega
      rw [hidx] at hx
      have hx' : as[i - (k + 1)]? = some x := by simpa [List.getElem?_cons_succ] using hx
      have hhi' : i < (k+1) + as.length := by omega
      have hmem := ih (k+1) i x (by omega) hhi' hx'
      exact List.mem_cons_of_mem (a, k) (by simpa [List.zipIdx_cons] using hmem)

theorem pairwise_filterMap_snd : ∀ {α : Type} (L : List (α × Nat)) (P : α × Nat → Bool),
    L.Pairwise (fun p q => p.2 < q.2) →
    (L.filterMap (fun p => if P p then some p.2 else none)).Pairwise (· < ·) := by
  intro α L
  induction L with
  | nil =>
    intro P h
    simp [List.filterMap]
  | cons a L ih =>
    intro P h
    have hp := List.pairwise_cons.mp h
    by_cases hPa : P a = true
    · simp only [List.filterMap_cons, hPa, ↓reduceIte]
      constructor
      · intro c hc
        rw [List.mem_filterMap] at hc
        rcases hc with ⟨p, hpL, hpf⟩
        have hlt := hp.1 p hpL
        by_cases hPp : P p = true
        · have hcval : p.2 = c := by simpa [hPp] using hpf
          omega
        · simp [hPp] at hpf
      · exact ih P hp.2
    · have hfilt : (a :: L).filterMap (fun p => if P p then some p.2 else none) =
          L.filterMap (fun p => if P p then some p.2 else none) := by
        simp [hPa]
      rw [hfilt]
      exact ih P hp.2

theorem pairwise_filterMap_le (L : List Nat) (F : Nat → Option Nat)
    (hL : L.Pairwise (· < ·))
    (hmono : ∀ a ∈ L, ∀ b ∈ L, a < b → ∀ i, F a = some i → ∀ j, F b = some j → i ≤ j) :
    (L.filterMap F).Pairwise (· ≤ ·) := by
  induction L with
  | nil => simp [List.filterMap]
  | cons a L ih =>
    have hp := List.pairwise_cons.mp hL
    rw [List.filterMap_cons]
    split
    · next hnone =>
      exact ih hp.2 (by
        intro x hx y hy hxy i hi j hj
        exact hmono x (by simp [hx]) y (by simp [hy]) hxy i hi j hj)
    · next i hiF =>
      constructor
      · intro c hc
        rw [List.mem_filterMap] at hc
        rcases hc with ⟨b, hbL, hbF⟩
        have hlt := hp.1 b hbL
        exact hmono a (by simp) b (by simp [hbL]) hlt i hiF c hbF
      · exact ih hp.2 (by
          intro x hx y hy hxy j hjx k hky
          exact hmono x (by simp [hx]) y (by simp [hy]) hxy j hjx k hky)

theorem F_some_eq_findIdx (ends : List Nat) (len pos idx : Nat)
    (h : (let k := ends.findIdx (fun e => decide (pos < e))
          ends[k]?.bind (fun e => if pos + len ≤ e then some k else none)) = some idx) :
    ends.findIdx (fun e => decide (pos < e)) = idx := by
  let k := ends.findIdx (fun e => decide (pos < e))
  change (ends[k]?.bind (fun e => if pos + len ≤ e then some k else none)) = some idx at h
  rcases hget : ends[k]? with _ | e
  · rw [hget] at h
    simp at h
  · rw [hget] at h
    simp at h
    exact h.2

theorem exists_mem_of_not_empty {α : Type} {l : List α} (h : !l.isEmpty = true) :
    ∃ x, x ∈ l := by
  have hne : l ≠ [] := by
    intro heq
    subst l
    simp at h
  exact List.exists_mem_of_ne_nil l hne

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_72276bbb1e
