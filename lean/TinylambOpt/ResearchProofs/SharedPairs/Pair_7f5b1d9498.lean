import TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7f5b1d9498
open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

namespace V1
theorem getLast_cons_getD (a : Option Nat) (l : List (Option Nat)) (base : Option Nat) :
    ((a :: l).getLast?).getD base = (l.getLast?).getD a := by
  rw [List.getLast?_cons]
  cases hl : l.getLast? <;> simp [hl]

theorem replay_fold_eq_last (known : List Nat) (k : Nat) : ∀ (log : List Entry) base,
    log.foldl (apply known k) base = ((edits known k log).getLast?).getD base := by
  intro log
  induction log with
  | nil => intro base; rfl
  | cons r rs ih =>
      intro base
      cases hr : r.action with
      | put key val =>
          by_cases h : key == k && known.contains r.owner
          · have h' := h
            simp only [Bool.and_eq_true] at h'
            have hkey : key = k := beq_iff_eq.mp h'.1
            have hcont : r.owner ∈ known := by simpa using h'.2
            simp only [List.foldl_cons]
            simp [apply, hr, hkey, hcont]
            rw [ih val]
            simp [edits, hr, hkey, hcont, getLast_cons_getD]
          · have h' := h
            simp only [Bool.and_eq_true] at h'
            have hfalse : ¬ (key = k ∧ r.owner ∈ known) := by
              intro hp
              exact h' ⟨by simp [hp.1], by simpa [hp.2]⟩
            simp [edits, apply, hr, hfalse, ih]
      | commit => simp [edits, apply, hr, ih]
      | abort => simp [edits, apply, hr, ih]
      | marker => simp [edits, apply, hr, ih]

theorem getD_append (A B : List (Option Nat)) (base : Option Nat) :
    ((A ++ B).getLast?).getD base = (B.getLast?).getD ((A.getLast?).getD base) := by
  cases B <;> simp

theorem mem_lt_max_getD_add_one (l : List Nat) (x : Nat) (hx : x ∈ l) :
    x < (l.max?.getD 0) + 1 := by
  cases l with
  | nil => simp at hx
  | cons a tl =>
      have hxle : x ≤ (a :: tl).max (by simp) := List.le_max_of_mem hx
      simp [List.max, List.max?] at hxle ⊢
      omega

theorem replay_segments (W : List Nat) k : ∀ (segs : List (List Entry)) base,
    segs.foldl (fun s seg => seg.foldl (apply W k) s) base =
      ((segs.flatMap (edits W k)).getLast?).getD base := by
  intro segs
  induction segs with
  | nil => intro base; simp
  | cons seg segs ih =>
      intro base
      simp only [List.foldl_cons, List.flatMap_cons]
      rw [replay_fold_eq_last W k seg base]
      rw [ih (((edits W k seg).getLast?).getD base)]
      rw [getD_append]

theorem edits_flatten (W : List Nat) k (segs : List (List Entry)) :
    segs.flatMap (edits W k) = edits W k segs.flatten := by
  induction segs with
  | nil => simp [edits]
  | cons seg segs ih => simp [edits, ih]

theorem edits_filter_owner (known : List Nat) (k owner : Nat) (log : List Entry)
    (h : owner ∉ known) :
    edits known k (log.filter (fun r => r.owner != owner)) = edits known k log := by
  let f : Entry → Option (Option Nat) := fun r =>
    match r.action with
    | .put key v => if key == k && known.contains r.owner then some v else none
    | _ => none
  have hfun : ∀ r : Entry, (if (r.owner != owner) = true then f r else none) = f r := by
    intro r
    by_cases hro : r.owner == owner
    · have heq : r.owner = owner := beq_iff_eq.mp hro
      have hdrop : (r.owner != owner) = false := by simp [heq]
      have hf : f r = none := by
        cases hr : r.action with
        | put key val =>
            have hnot : ¬ ((key == k) = true ∧ known.contains r.owner = true) := by
              intro hp
              have hk : key = k := beq_iff_eq.mp hp.1
              have hc : r.owner ∈ known := by simpa using hp.2
              exact h (by simpa [heq] using hc)
            have hb : (key == k && known.contains r.owner) = false := by
              simpa [Bool.and_eq_true] using hnot
            have hnotP : ¬ (key = k ∧ r.owner ∈ known) := by
              intro hp
              exact hnot ⟨by simp [hp.1], by simpa [hp.2]⟩
            simp [f, hr, hnotP]
        | commit => simp [f, hr]
        | abort => simp [f, hr]
        | marker => simp [f, hr]
      simp [hdrop, hf]
    · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
      have hkeep : (r.owner != owner) = true := by simp [hroP]
      simp [hkeep]
  change List.filterMap f (log.filter (fun r => r.owner != owner)) = List.filterMap f log
  rw [List.filterMap_filter]
  induction log with
  | nil => rfl
  | cons r rs ih =>
      rw [List.filterMap_cons, List.filterMap_cons, hfun r, ih]

theorem edits_congr_of_owners (L : List Entry) (W1 W2 : List Nat) (k : Nat)
    (h : ∀ owner key v, Entry.mk owner (.put key v) ∈ L → (owner ∈ W1 ↔ owner ∈ W2)) :
    edits W1 k L = edits W2 k L := by
  let f : List Nat → Entry → Option (Option Nat) := fun W r =>
    match r.action with
    | .put key v => if key == k && W.contains r.owner then some v else none
    | _ => none
  have hfun : ∀ r ∈ L, f W1 r = f W2 r := by
    intro r hrL
    cases hr : r.action with
    | put key val =>
        have hh : Entry.mk r.owner (.put key val) = r := by
          cases r with
          | mk o a =>
              cases hr
              rfl
        have hmem : Entry.mk r.owner (.put key val) ∈ L := by
          rw [hh]
          exact hrL
        have hiff := h r.owner key val hmem
        by_cases hk : key = k
        · by_cases hw1 : r.owner ∈ W1
          · have hw2 : r.owner ∈ W2 := hiff.mp hw1
            simp [f, hr, hk, hw1, hw2]
          · have hw2 : ¬ r.owner ∈ W2 := by intro h2; exact hw1 (hiff.mpr h2)
            simp [f, hr, hk, hw1, hw2]
        · simp [f, hr, hk]
    | commit => simp [f, hr]
    | abort => simp [f, hr]
    | marker => simp [f, hr]
  change List.filterMap (f W1) L = List.filterMap (f W2) L
  induction L with
  | nil => rfl
  | cons r rs ih =>
      have htail : ∀ owner key v, Entry.mk owner (.put key v) ∈ rs → (owner ∈ W1 ↔ owner ∈ W2) := by
        intro o k' v hm
        apply h o k' v
        exact List.mem_cons_of_mem r hm
      have htailpred : ∀ (o k' : Nat) (v : Option Nat), Entry.mk o (.put k' v) ∈ rs → (o ∈ W1 ↔ o ∈ W2) := by
        intro o k' v hm
        apply h o k' v
        exact List.mem_cons_of_mem r hm
      have htailfun : ∀ x ∈ rs, f W1 x = f W2 x := by
        intro x hx
        apply hfun
        exact List.mem_cons_of_mem r hx
      rw [List.filterMap_cons, List.filterMap_cons, hfun r (by simp), ih htailpred htailfun]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7f5b1d9498
