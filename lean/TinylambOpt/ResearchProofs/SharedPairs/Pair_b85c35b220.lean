import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

namespace V1
def samples : List Rope :=
  [ .lit [], .lit [48], .lit [57], .lit [65], .lit [48, 57], .lit [57, 65, 48],
    .cat (.lit [48]) (.lit [65]), .cat (.lit [65, 49]) (.lit [57]),
    .rep 0 (.lit [48]), .rep 2 (.lit [57]), .rep 3 (.lit []),
    .rep 2 (.lit [48, 65, 57]), .cat (.rep 2 (.lit [65])) (.lit [50]) ]

def sampleIds : List Nat := [0, 1, 2, 9]

theorem chain_length (a b : Table) : (chain a b).length = a.length := by
  simp [chain]

theorem applyT_chain (a b : Table) (q : Nat) (hq : q < a.length) :
    applyT (chain a b) q = applyT b (applyT a q) := by
  have hq' : q < (chain a b).length := by simpa [chain_length] using hq
  simp [applyT, chain, List.getElem?_eq_getElem hq', List.getElem?_eq_getElem hq]

theorem power_length (n : Nat) (t : Table) : (power n t).length = t.length := by
  induction n using Nat.strongRecOn with
  | _ n ih =>
      by_cases hn : n = 0
      · simp [power, hn]
      · have hpos : 0 < n := by omega
        have hhalf : (power (n / 2) t).length = t.length :=
          ih (n / 2) (Nat.div_lt_self hpos (by decide : 1 < 2))
        unfold power
        rw [dif_neg hn]
        dsimp only
        by_cases heven : n % 2 == 0
        · simp [heven, chain_length, hhalf]
        · simp [heven, chain_length, hhalf]

theorem getD_range (i n : Nat) (hi : i < n) : (List.range n)[i]?.getD i = i := by
  have hi' : i < (List.range n).length := by simpa using hi
  simp [List.getElem?_eq_getElem hi']

theorem applyT_power_zero (t : Table) (q : Nat) (hq : q < t.length) :
    applyT (power 0 t) q = q := by
  simp [power, applyT, getD_range q t.length hq]

end V1

namespace V2
def samples : List Rope :=
  [ .lit [], .lit [13], .lit [10], .lit [13, 10], .lit [65, 13, 10], .lit [10, 13],
    .cat (.lit [65, 13]) (.lit [10]), .cat (.lit [13]) (.lit [10, 65]),
    .rep 0 (.lit [13]), .rep 2 (.lit [13, 10]), .rep 3 (.lit []),
    .rep 2 (.lit [65, 13, 10]), .cat (.rep 2 (.lit [13])) (.lit [10]) ]

end V2

namespace V3
def samples : List Rope :=
  [ .lit [], .lit [0], .lit [65, 66], .lit [65, 0, 66], .lit [0, 0],
    .cat (.lit [65]) (.lit [66, 0]), .cat (.lit [0]) (.lit [65]),
    .rep 0 (.lit [0]), .rep 2 (.lit [65]), .rep 3 (.lit []),
    .rep 2 (.lit [65, 0]), .cat (.rep 2 (.lit [65, 66])) (.lit [0]) ]

end V3

namespace V4
def samples : List Rope :=
  [ .lit [], .lit [34], .lit [65], .lit [34, 34], .lit [65, 34, 66],
    .cat (.lit [34]) (.lit [65]), .cat (.lit [65, 34]) (.lit [34]),
    .rep 0 (.lit [34]), .rep 2 (.lit [65]), .rep 3 (.lit [34, 34]),
    .rep 2 (.lit [34, 65]), .cat (.rep 2 (.lit [65])) (.lit [34]) ]

end V4

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b85c35b220
