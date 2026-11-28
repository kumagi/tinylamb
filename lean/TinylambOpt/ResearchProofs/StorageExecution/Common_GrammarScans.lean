import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchProofs.StdHelperCommon

set_option maxHeartbeats 0
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.StorageExecution.Common_GrammarScans
open TinylambOpt.ResearchProofs.StdHelperCommon
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
open TinylambOpt.ResearchGoals.Compression.Wire

structure Sample where
  rope : Rope
  q : Nat
  n : Nat

def samples : List Rope :=
  [ .lit [], .lit [13], .lit [10], .lit [13, 10], .lit [65, 13, 10], .lit [10, 13],
    .cat (.lit [65, 13]) (.lit [10]), .cat (.lit [13]) (.lit [10, 65]),
    .rep 0 (.lit [13]), .rep 2 (.lit [13, 10]), .rep 3 (.lit []),
    .rep 2 (.lit [65, 13, 10]), .cat (.rep 2 (.lit [13])) (.lit [10]) ]

def Good (t : Table) : Prop := t.length = 3 ∧ ∀ v ∈ t, v < 3

theorem bad_append (xs ys : Bytes) :
    (∃ b ∈ xs ++ ys, 128 ≤ b) ↔
      (∃ b ∈ xs, 128 ≤ b) ∨ (∃ b ∈ ys, 128 ≤ b) := by
  constructor
  · rintro ⟨b, hbmem, hb128⟩
    rcases List.mem_append.mp hbmem with h | h
    · exact Or.inl ⟨b, h, hb128⟩
    · exact Or.inr ⟨b, h, hb128⟩
  · rintro (⟨b, hbmem, hb128⟩ | ⟨b, hbmem, hb128⟩)
    · exact ⟨b, List.mem_append.mpr (Or.inl hbmem), hb128⟩
    · exact ⟨b, List.mem_append.mpr (Or.inr hbmem), hb128⟩

theorem gs_power_length (n : Nat) (t : Table) :
    (power n t).length = t.length := by
  induction n using Nat.strongRecOn generalizing t with
  | ind n ih =>
      unfold power
      split
      · simp [List.length_range]
      · rename_i hn
        split <;> simp only [chain, List.length_map] <;>
          exact ih (n / 2) (Nat.div_lt_self (by omega) (by decide)) t

theorem replicate_succ_append (n : Nat) (xs : Bytes) :
    List.replicate (n + 1) xs = List.replicate n xs ++ [xs] := by
  induction n with
  | zero => simp
  | succ n ih =>
      simpa [List.replicate_succ, ih]

theorem exists_or_bad (xs ys : Bytes) :
    (∃ b, (b ∈ xs ∨ b ∈ ys) ∧ 128 ≤ b) ↔
      (∃ b ∈ xs, 128 ≤ b) ∨ (∃ b ∈ ys, 128 ≤ b) := by
  constructor
  · rintro ⟨b, h | h, hb⟩
    · exact Or.inl ⟨b, h, hb⟩
    · exact Or.inr ⟨b, h, hb⟩
  · rintro (⟨b, h, hb⟩ | ⟨b, h, hb⟩)
    · exact ⟨b, Or.inl h, hb⟩
    · exact ⟨b, Or.inr h, hb⟩

theorem gc_take_add_eq_append (xs : List Nat) (a b : Nat) :
    xs.take (a + b) = xs.take a ++ (xs.drop a).take b := by
  induction a generalizing xs with
  | zero => simp
  | succ a ih =>
      cases xs with
      | nil => simp
      | cons x xs =>
          simp only [Nat.succ_add, List.take_succ_cons, List.drop_succ_cons]
          rw [ih]
          simp

theorem gs_take_flatten_replicate_part (k n : Nat) (s : List Nat)
    (hs : 0 < s.length) (hlt : n < k * s.length) :
    ((List.replicate k s).flatten).take n =
      (List.replicate (n / s.length) s).flatten ++ s.take (n % s.length) := by
  induction k using Nat.strongRecOn generalizing n with
  | ind k ih =>
      cases k with
      | zero => simp at hlt
      | succ k =>
          rw [List.replicate_succ, List.flatten_cons, List.take_append]
          by_cases hn : n ≤ s.length
          · by_cases heq : n = s.length
            · subst n
              rw [Nat.sub_self, List.take_zero, List.append_nil,
                Nat.div_self hs, Nat.mod_self s.length]
              simp [List.replicate_succ, List.flatten_cons]
            · have hltn : n < s.length := by omega
              rw [Nat.sub_eq_zero_of_le hn, List.take_zero, List.append_nil,
                Nat.div_eq_of_lt hltn, Nat.mod_eq_of_lt hltn]
              simp
          · have hgt : s.length < n := by omega
            have hsub : n - s.length < k * s.length := by
              rw [Nat.succ_mul] at hlt
              omega
            have ih' := ih k (Nat.lt_succ_self k) (n - s.length) hsub
            rw [ih']
            have hrec : n = s.length + (n - s.length) := by omega
            have hdiv : n / s.length = (n - s.length) / s.length + 1 :=
              (congrArg (fun t => t / s.length) hrec).trans
                (Nat.add_div_left (n - s.length) hs)
            have hmod : n % s.length = (n - s.length) % s.length :=
              (congrArg (fun t => t % s.length) hrec).trans
                (Nat.add_mod_left s.length (n - s.length))
            rw [hdiv, hmod, List.replicate_succ, List.flatten_cons]
            simp [List.append_assoc, List.take_of_length_le (Nat.le_of_lt hgt)]

theorem bad_flatten_replicate (k : Nat) (s : Bytes) :
    (∃ b ∈ (List.replicate k s).flatten, 128 ≤ b) ↔
      0 < k ∧ (∃ b ∈ s, 128 ≤ b) := by
  simp only [List.mem_flatten, List.mem_replicate]
  constructor
  · rintro ⟨b, ⟨l, ⟨hkne, hl⟩, hbl⟩, hb128⟩
    subst l
    exact ⟨Nat.pos_of_ne_zero hkne, ⟨b, hbl, hb128⟩⟩
  · rintro ⟨hkpos, ⟨b, hbmem, hb128⟩⟩
    exact ⟨b, ⟨s, ⟨Nat.ne_of_gt hkpos, rfl⟩, hbmem⟩, hb128⟩

theorem applyT_of_good {t : Table} (hg : Good t) {q : Nat} (hq : q < 3) :
    applyT t q < 3 := by
  dsimp [Good] at hg
  have hq' : q < t.length := by omega
  rw [applyT, List.getElem?_eq_getElem hq']
  simp only [Option.getD_some]
  exact hg.2 (t[q]) (List.getElem_mem hq')

theorem take_add_eq_append (xs : List Nat) (a b : Nat) :
    xs.take (a + b) = xs.take a ++ (xs.drop a).take b := by
  induction xs generalizing a b with
  | nil => simp
  | cons x xs ih =>
      cases a with
      | zero => simp
      | succ a => simp [Nat.succ_add, ih]

end TinylambOpt.ResearchProofs.StorageExecution.Common_GrammarScans
