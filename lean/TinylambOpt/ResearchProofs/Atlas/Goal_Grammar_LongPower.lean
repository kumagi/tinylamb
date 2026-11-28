import TinylambOpt.ResearchProofs.SharedPairs.Pair_595f81cf38
import TinylambOpt.ResearchGoals.Atlas.TextExecution

/-!
SQL string predicates can use encoded or summarized text when the modeled match,
boundaries, and collation are preserved.

Proved

- `Grammar.BoundaryHits` — `∀ a b p, p ≠ [] → (positions (a++b) p).length = (positions
  a p).length + (positions b p).length + crossing a b p`
- `Grammar.LongPower` — `∀ s p n, p ≠ [] → p.length ≤ s.length → (positions (expand
  (.repeat n (.literal s))) p).length = n*(positions s p).length + (n-1)*crossing s s
  p`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_Grammar_LongPower
open TinylambOpt.ResearchProofs.SharedPairs.Pair_595f81cf38.V1 (and_true atChar_eq_get countP_split cross_count_eq cross_hit_iff crossing_append_of_le crossing_empty crossing_rep_succ filter_range_shift get_replicate_flatten hit hit_append_of_le hit_append_right hit_iff hit_length isPrefixOf_eq_take len_sh_add_lim length_expand positions_length_count prefix_append_iff_of_le prefix_take_boundary rep_append_comm rep_succ seam_append_of_le seam_len take_drop_filterMap)

open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Grammar

/-! Exhaustive check over short binary words (length <= 3, repetitions up to 6) found no counterexample; the goal is true. The proof below establishes the general boundary-hit counting lemma and then proves the power formula by induction. -/

















theorem sound_BoundaryHits : BoundaryHits.Goal := by
  intro a b p hp
  let P : Nat → Bool := hit (a ++ b) p
  have hlen : (a ++ b).length + 1 = a.length + (b.length + 1) := by simp; omega
  have hsplitRange : List.range ((a ++ b).length + 1) =
      List.range a.length ++ (List.range (b.length + 1)).map (fun j => a.length + j) := by
    rw [hlen]
    exact List.range_add
  have htotal : (positions (a ++ b) p).length =
      (List.range a.length).countP P +
        (List.range (b.length + 1)).countP (fun j => P (a.length + j)) := by
    rw [positions_length_count]
    change (List.range ((a ++ b).length + 1)).countP P = _
    rw [hsplitRange, List.countP_append, List.countP_map]
    rfl
  have hright : (List.range (b.length + 1)).countP (fun j => P (a.length + j)) =
      (positions b p).length := by
    rw [positions_length_count]
    apply List.countP_congr
    intro j hj
    have hjlt : j < b.length + 1 := by simpa [List.mem_range] using hj
    have hjle : j ≤ b.length := by omega
    change (P (a.length + j) = true) ↔ (hit b p j = true)
    dsimp [P]
    rw [hit_append_right a b p j hjle]
  have hposa : (positions a p).length = (List.range a.length).countP (hit a p) := by
    rw [positions_length_count]
    rw [List.range_succ, List.countP_append]
    simp [hit, hp]
  have hinside :
      (List.range a.length).countP (fun i => P i && decide (i + p.length ≤ a.length)) =
        (positions a p).length := by
    rw [hposa]
    apply List.countP_congr
    intro i hi
    change (P i && decide (i + p.length ≤ a.length) = true) ↔ (hit a p i = true)
    by_cases hle : i + p.length ≤ a.length
    · have hlebool : decide (i + p.length ≤ a.length) = true := by simp [hle]
      simp [hlebool]
      dsimp [P]
      rw [hit_append_of_le a b p i hle]
    · have hlebool : decide (i + p.length ≤ a.length) = false := by simp [hle]
      simp [hlebool]
      have hn : ¬ hit a p i = true := by
        intro hhit
        have hb := hit_length a p i hp hhit
        omega
      exact Bool.eq_false_of_ne_true hn
  have hsplit := countP_split (List.range a.length) P
      (fun i => decide (i + p.length ≤ a.length))
  rw [htotal, hsplit, hinside, cross_count_eq a b p hp, hright]
  omega











theorem sound_LongPower : LongPower.Goal := by
  intro s p n hp hle
  induction n with
  | zero =>
      simp [expand, positions, hp]
  | succ n ih =>
      rw [rep_succ]
      rw [sound_BoundaryHits (expand (.repeat n (.literal s))) s p hp]
      rw [ih]
      by_cases hn : n = 0
      · subst n
        simp [expand, positions, hp, crossing_empty]
      · obtain ⟨k, rfl⟩ := Nat.exists_eq_succ_of_ne_zero hn
        rw [crossing_rep_succ s p hp hle k]
        simp only [Nat.succ_eq_add_one, Nat.add_sub_cancel_right, Nat.add_mul, Nat.one_mul]
        omega

theorem sound_Grammar_LongPower : Grammar.LongPower.Goal := sound_LongPower

end TinylambOpt.ResearchProofs.Atlas.Goal_Grammar_LongPower
