import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

namespace V1
def samples : List Rope :=
  [ .lit [], .lit [47], .lit [65], .lit [47, 65], .lit [65, 47],
    .cat (.lit [47]) (.lit [65]), .cat (.lit [65]) (.lit [47]),
    .rep 0 (.lit [47]), .rep 3 (.lit [65]), .rep 2 (.lit [47]),
    .rep 2 (.lit []), .cat (.rep 2 (.lit [65, 66])) (.lit [47]) ]

def Good (t : Table) : Prop := t.length = 3 ∧ ∀ v ∈ t, v < 3

def StepBounded (r : Reader) : Prop := ∀ q b, q < r.states → r.step q b < r.states

theorem chain_length (a b : Table) : (chain a b).length = a.length := by
  simp [chain]

theorem power_unfold (n : Nat) (t : Table) (hn : n ≠ 0) :
    power n t =
      let h := power (n / 2) t
      let sq := chain h h
      if n % 2 == 0 then sq else chain sq t := by
  rw [power.eq_def n t]
  simp [hn]

theorem applyT_chain (a b : Table) (q : Nat) (hq : q < a.length) :
    applyT (chain a b) q = applyT b (applyT a q) := by
  have hq' : q < (chain a b).length := by simpa [chain_length]
  simp [applyT, List.getElem?_eq_getElem hq, chain]

theorem power_length (n : Nat) (t : Table) : (power n t).length = t.length := by
  induction n using Nat.strongRecOn with
  | _ n ih =>
      by_cases hn : n = 0
      · simp [power, hn]
      · have hpos : 0 < n := by omega
        have hhalf : (power (n / 2) t).length = t.length :=
          ih (n / 2) (Nat.div_lt_self hpos (by decide : 1 < 2))
        unfold power
        rw [dite_eq_right hn]
        dsimp only
        by_cases heven : n % 2 == 0
        · simp [heven, chain_length, hhalf]
        · simp [heven, chain_length, hhalf]

theorem power_zero (t : Table) : power 0 t = List.range t.length := by
  unfold power
  simp

theorem applyT_of_good {t : Table} (hg : Good t) {q : Nat} (hq : q < 3) :
    applyT t q < 3 := by
  dsimp [Good] at hg
  have hq' : q < t.length := by omega
  rw [applyT, List.getElem?_eq_getElem hq']
  simp only [Option.getD_some]
  exact hg.2 (t[q]) (List.getElem_mem hq')

theorem getD_range (i n : Nat) (hi : i < n) : (List.range n)[i]?.getD i = i := by
  have hi' : i < (List.range n).length := by simpa using hi
  simp [List.getElem?_eq_getElem hi']


theorem applyT_power_zero (t : Table) (q : Nat) (hq : q < t.length) :
    applyT (power 0 t) q = q := by
  simp [power, applyT, getD_range q t.length hq]

theorem chain_good {a b : Table} (ha : Good a) (hb : Good b) :
    Good (chain a b) := by
  dsimp [Good] at ha hb ⊢
  constructor
  · simpa [chain_length] using ha.1
  · intro v hv
    simp [chain] at hv
    rcases hv with ⟨q, hqmem, rfl⟩
    exact applyT_of_good hb (ha.2 q hqmem)

theorem good_power {t : Table} (hg : Good t) : ∀ n, Good (power n t) := by
  dsimp [Good] at hg ⊢
  intro n
  induction n using Nat.strongRecOn with
  | _ n ih =>
      by_cases hn : n = 0
      · subst n
        constructor
        · simp [power, hg.1]
        · intro v hv
          simp [power, List.mem_range] at hv
          omega
      · have hpos : 0 < n := Nat.pos_of_ne_zero hn
        have hdiv : n / 2 < n := Nat.div_lt_self hpos (by decide)
        have hgHalf : Good (power (n / 2) t) := ih (n / 2) hdiv
        have hgSq : Good (chain (power (n / 2) t) (power (n / 2) t)) :=
          chain_good hgHalf hgHalf
        unfold power
        simp only [hn, dite_false]
        by_cases heven : n % 2 = 0
        · simpa [Good, heven] using hgSq
        · have hodd : n % 2 = 1 := by omega
          simpa [Good, hodd] using chain_good hgSq hg

theorem take_add_eq_append (xs : List Nat) (a b : Nat) :
    xs.take (a + b) = xs.take a ++ (xs.drop a).take b := by
  induction xs generalizing a b with
  | nil => simp
  | cons x xs ih =>
      cases a with
      | zero => simp
      | succ a => simp [Nat.succ_add, ih]

end V1

namespace V2
def samples : List Rope :=
  [ .lit [], .lit [48], .lit [57], .lit [65], .lit [48, 57], .lit [57, 65, 48],
    .cat (.lit [48]) (.lit [65]), .cat (.lit [65, 49]) (.lit [57]),
    .rep 0 (.lit [48]), .rep 2 (.lit [57]), .rep 3 (.lit []),
    .rep 2 (.lit [48, 65, 57]), .cat (.rep 2 (.lit [65])) (.lit [50]) ]

end V2

namespace V3
theorem applyT_chain (a b : Table) (q : Nat) (hq : q < a.length) :
    applyT (chain a b) q = applyT b (applyT a q) := by
  simp [applyT, List.getElem?_eq_getElem hq, chain]

end V3

end TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
