import TinylambOpt.ResearchProofs.SharedPairs.Pair_49a3d130c7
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
- `Grammar.ShortPower` — `∀ s p n, s ≠ [] → p ≠ [] → let period := s.length let probe
  := expand (.repeat (p.length/period+2) (.literal s)) (positions (expand (.repeat n
  (.literal s))) p).length = ((List.range period).map (fun i => if p.isPrefixOf
  (probe.drop i) && i+p.length ≤ n*period then (n*period-i-p.length)/period+1 else
  0)).sum`
- `Grammar.SliceDecode` — `∀ g l w, ((expand g).drop l).take w = (List.range
  w).filterMap (fun j => atChar g (l+j))`
-/

namespace TinylambOpt.ResearchProofs.Atlas.TextExecution.Grammar
open TinylambOpt.ResearchProofs.SharedPairs.Pair_49a3d130c7.V1 (countP_eq_sum_map countP_le_range countP_range_mul countP_range_succ count_steps probe_period_bound sum_map_add sum_map_zero take_eq_of_getElem?_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_595f81cf38.V1 (and_true atChar_eq_get countP_split cross_count_eq cross_hit_iff crossing_append_of_le crossing_empty crossing_rep_succ filter_range_shift get_replicate_flatten hit hit_append_of_le hit_append_right hit_iff hit_length isPrefixOf_eq_take len_sh_add_lim length_expand positions_length_count prefix_append_iff_of_le prefix_take_boundary rep_append_comm rep_succ seam_append_of_le seam_len take_drop_filterMap)

open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Grammar

set_option maxHeartbeats 0

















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

private theorem rep_length (s : Word) (n : Nat) :
    (expand (.repeat n (.literal s))).length = n * s.length := by
  rw [← length_expand]
  simp [length]



private theorem probe_enough (s p : Word) (hs : s ≠ []) (hp : p ≠ [])
    (i : Nat) (hi : i < s.length) :
    p.length ≤ ((expand (.repeat (p.length / s.length + 2) (.literal s))).drop i).length := by
  simp [List.length_drop, rep_length]
  have hb := probe_period_bound s p hs
  omega

private theorem rep_take_eq_probe (s p : Word) (hs : s ≠ []) (hp : p ≠ []) (n j : Nat)
    (hj : j + p.length ≤ n * s.length) :
    ((expand (.repeat n (.literal s))).drop j).take p.length =
      ((expand (.repeat (p.length / s.length + 2) (.literal s))).drop (j % s.length)).take p.length := by
  have hL : 0 < s.length := by
    cases s with
    | nil => simp at hs
    | cons x xs => simp
  apply take_eq_of_getElem?_eq
  intro k hk
  rw [List.getElem?_drop, List.getElem?_drop]
  dsimp [expand]
  rw [get_replicate_flatten, get_replicate_flatten]
  have hjlt : j + k < n * s.length := by omega
  have hqb := probe_period_bound s p hs
  have hqbound : j % s.length + k < (p.length / s.length + 2) * s.length := by
    have hmodlt : j % s.length < s.length := Nat.mod_lt _ hL
    omega
  rw [if_pos hjlt, if_pos hqbound]
  have hmod : (j + k) % s.length = (j % s.length + k) % s.length := by
    rw [Nat.add_mod, Nat.add_mod]
    simp [Nat.mod_mod]
  rw [hmod]

private theorem rep_hit_iff (s p : Word) (hs : s ≠ []) (hp : p ≠ []) (n j : Nat) :
    hit (expand (.repeat n (.literal s))) p j = true ↔
      j + p.length ≤ n * s.length ∧
        hit (expand (.repeat (p.length / s.length + 2) (.literal s))) p (j % s.length) = true := by
  have hrepLen := rep_length s n
  have hmodlt : j % s.length < s.length := Nat.mod_lt _ (by
    cases s with
    | nil => simp at hs
    | cons x xs => simp)
  constructor
  · intro h
    have hlen := hit_length (expand (.repeat n (.literal s))) p j hp h
    have hlen' : j + p.length ≤ n * s.length := by simpa [hrepLen] using hlen
    have hleR : p.length ≤ ((expand (.repeat n (.literal s))).drop j).length := by
      simp [hrepLen]
      omega
    have htR : ((expand (.repeat n (.literal s))).drop j).take p.length = p :=
      (isPrefixOf_eq_take p _ hleR).mp (by simpa [hit] using h)
    have htP : ((expand (.repeat (p.length / s.length + 2) (.literal s))).drop
        (j % s.length)).take p.length = p := by
      calc
        ((expand (.repeat (p.length / s.length + 2) (.literal s))).drop
            (j % s.length)).take p.length =
            ((expand (.repeat n (.literal s))).drop j).take p.length :=
          (rep_take_eq_probe s p hs hp n j hlen').symm
        _ = p := htR
    have hleP := probe_enough s p hs hp (j % s.length) hmodlt
    constructor
    · exact hlen'
    · exact (isPrefixOf_eq_take p _ hleP).mpr htP
  · rintro ⟨hlen, hprobe⟩
    have hleP := probe_enough s p hs hp (j % s.length) hmodlt
    have htP : ((expand (.repeat (p.length / s.length + 2) (.literal s))).drop
        (j % s.length)).take p.length = p :=
      (isPrefixOf_eq_take p _ hleP).mp (by simpa [hit] using hprobe)
    have htR : ((expand (.repeat n (.literal s))).drop j).take p.length = p := by
      calc
        ((expand (.repeat n (.literal s))).drop j).take p.length =
            ((expand (.repeat (p.length / s.length + 2) (.literal s))).drop
              (j % s.length)).take p.length :=
          rep_take_eq_probe s p hs hp n j hlen
        _ = p := htP
    have hleR : p.length ≤ ((expand (.repeat n (.literal s))).drop j).length := by
      simp [hrepLen]
      omega
    exact (isPrefixOf_eq_take p _ hleR).mpr htR








theorem sound_ShortPower : ShortPower.Goal := by
  intro s p n hs hp
  dsimp only
  let L := s.length
  let m := p.length
  let q := m / L + 2
  let probe := expand (.repeat q (.literal s))
  let repN := expand (.repeat n (.literal s))
  have hLpos : 0 < L := by
    dsimp [L]
    cases s with
    | nil => simp at hs
    | cons x xs => simp
  have hmpos : 0 < m := by
    dsimp [m]
    cases p with
    | nil => simp at hp
    | cons x xs => simp
  have htotal : (positions repN p).length = (List.range (n * L)).countP (hit repN p) := by
    rw [positions_length_count]
    have hrepLen : repN.length = n * L := by
      dsimp [repN]
      exact rep_length s n
    rw [hrepLen]
    rw [List.range_succ, List.countP_append]
    have hlast : hit repN p (n * L) = false := by
      rw [← hrepLen]
      unfold hit
      cases p with
      | nil => simp at hp
      | cons x xs => simp
    simp [hlast]
  have hphases :
      (List.range (n * L)).countP (hit repN p) =
        ((List.range L).map (fun i =>
          (List.range n).countP (fun k => decide (i + k * L + m ≤ n * L) && hit probe p i))).sum := by
    rw [countP_range_mul]
    apply congrArg List.sum
    apply List.map_congr_left
    intro i hi
    have hiL : i < L := by simpa [List.mem_range] using hi
    apply List.countP_congr
    intro k hk
    have hklt : k < n := by simpa [List.mem_range] using hk
    have hkn : k + 1 ≤ n := Nat.succ_le_of_lt hklt
    have hmul : (k + 1) * L ≤ n * L := Nat.mul_le_mul_right L hkn
    have hjlt : i + k * L < n * L := by
      rw [Nat.succ_mul] at hmul
      omega
    have hmod : (i + k * L) % L = i := by
      rw [Nat.add_mul_mod_self_right]
      exact Nat.mod_eq_of_lt hiL
    have hh := rep_hit_iff s p hs hp n (i + k * L)
    constructor
    · intro h
      have hb := hh.mp h
      have hb2 : hit probe p i = true := by simpa [probe, q, L, hmod] using hb.2
      have hb1 : i + k * L + m ≤ n * L := by simpa [L, m] using hb.1
      simp [hb1, hb2]
    · intro h
      have hb1 : i + k * L + m ≤ n * L := by
        have hcond := (and_true h).1
        exact decide_eq_true_eq.mp hcond
      have hb2 : hit probe p i = true := by
        exact (and_true h).2
      exact hh.mpr ⟨hb1, by simpa [probe, q, L, hmod] using hb2⟩
  have hphase2 :
      ((List.range L).map (fun i =>
          (List.range n).countP (fun k => decide (i + k * L + m ≤ n * L) && hit probe p i))).sum =
        ((List.range L).map (fun i =>
          if hit probe p i && i + m ≤ n * L then (n * L - i - m) / L + 1 else 0)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro i hi
    have hiL : i < L := by simpa [List.mem_range] using hi
    by_cases hprobe : hit probe p i = true
    · have hc := count_steps n L i m hLpos hiL hmpos
      have hc' : (List.range n).countP
          (fun k => decide (i + k * L + m ≤ n * L) && hit probe p i) =
          (List.range n).countP (fun k => decide (i + k * L + m ≤ n * L)) := by
        apply List.countP_congr
        intro k hk
        simp [hprobe]
      rw [hc', hc]
      by_cases hle : i + m ≤ n * L <;> simp [hprobe, hle]
    · have hz : (List.range n).countP
          (fun k => decide (i + k * L + m ≤ n * L) && hit probe p i) = 0 := by
        apply List.countP_eq_zero.mpr
        intro k hk
        simp [hprobe]
      rw [hz]
      simp [hprobe]
  rw [htotal, hphases, hphase2]
  simp [L, m, q, probe, hit, List.isPrefixOf_iff_prefix]

theorem sound_SliceDecode : SliceDecode.Goal := by
  intro g l w
  rw [take_drop_filterMap (expand g) l w]
  simp [atChar_eq_get]

end TinylambOpt.ResearchProofs.Atlas.TextExecution.Grammar
