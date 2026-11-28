import TinylambOpt.ResearchProofs.SharedPairs.Pair_577f79e4da
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance
import TinylambOpt.ResearchProofs.SharedPairs.Sig_bf36b6fa44

/-!
Snapshot maintenance must preserve the rows visible to a SQL transaction across edits,
retention, and compaction.

Proved

- `IntervalDeletes.FooterRuns` — `∀ n rs, let gaps := (pieces n rs).filter (fun r =>
  depth rs r.1 == 0) ((live n rs).length,(live n rs).sum) = ((gaps.map (fun (a,b) =>
  b-a)).sum,(gaps.map (fun (a,b) => choose2 b-choose2 a)).sum)`
- `IntervalDeletes.LiveSelect` — `∀ n rs (k : Nat), seek ((pieces n rs).filter (fun r
  => !blocked rs r.1)) k = (live n rs)[k]?`
- `IntervalDeletes.OverlapDebt` — `∀ n a b, (live n (a++b)).length + ((live n a).countP
  (blocked b)) = (live n a).length`
- `IntervalDeletes.RebaseMask` — `∀ base n rs, ((List.range n).filter (fun i =>
  !blocked rs (base+i))) = live n (rs.map (fun (a,b) => (a-base,b-base)))`
- `IntervalDeletes.SignedEndpoints` — `∀ rs i, blocked rs i = decide (0 < depth rs i)`
-/

namespace TinylambOpt.ResearchProofs.Atlas.SnapshotMaintenance.IntervalDeletes
open TinylambOpt.ResearchProofs.SharedPairs.Sig_bf36b6fa44.V1 (depth_eq_count_hit)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_577f79e4da.V1 (blocked_append blocked_rebase bool_eq_of_iff countP_bool_eq_of_forall decide_pos_int endpoint_in_knots filter_and_not_count filter_flatMap_pieces head_le_mem hit_rebase knots_le_n knots_mem_n knots_mem_zero last_eq_of_mem_le length_flatMap_pieceRange mem_le_last mem_pieceRange_bounds partition_list pieceRange piece_knots piece_right_le_n range_split span_depth_contrib two_dvd_mul_consec)

open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.IntervalDeletes
open TinylambOpt.ResearchGoals.PairAggregates (choose2)

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! ### Signed endpoints -/




theorem sound_SignedEndpoints : SignedEndpoints.Goal := by
  intro rs i
  rw [depth_eq_count_hit]
  change blocked rs i = decide (0 < (rs.countP (fun r => hit r i) : Int))
  rw [decide_pos_int]
  unfold blocked
  induction rs with
  | nil => simp
  | cons r rs ih =>
      cases h : hit r i <;> simp [h, ih]

/-! ### Deletion union -/



theorem sound_OverlapDebt : OverlapDebt.Goal := by
  intro n a b
  unfold live
  have hba : ∀ i, blocked (a ++ b) i = (blocked a i || blocked b i) := blocked_append a b
  simpa [hba] using
    (filter_and_not_count (List.range n) (fun i => !blocked a i) (fun i => blocked b i))

/-! ### Rebasing a mask -/




theorem sound_RebaseMask : RebaseMask.Goal := by
  intro base n rs
  unfold live
  apply List.filter_congr
  intro i hi
  rw [blocked_rebase base i rs]

/-! ### Knot structure -/

private theorem pairwise_eraseDups_sorted : ∀ l : List Nat, l.Pairwise (· ≤ ·) →
    l.eraseDups.Pairwise (· < ·)
  | [], h => by simp
  | a :: as, h => by
      have hrel : ∀ b ∈ as, a ≤ b := fun b hb => List.rel_of_pairwise_cons h hb
      have htail : as.Pairwise (· ≤ ·) := h.of_cons
      rw [List.eraseDups_cons]
      constructor
      · intro b hb
        rw [List.mem_eraseDups] at hb
        rw [List.mem_filter] at hb
        have hab_le := hrel b hb.1
        have hne : a ≠ b := by
          intro heq
          have hbeq : b == a := by simp [heq]
          have hnot : (!b == a) = true := hb.2
          simp [hbeq] at hnot
        omega
      · exact pairwise_eraseDups_sorted (as.filter (fun b => !b == a)) (htail.filter _)
termination_by l => l.length
decreasing_by
  have hle := List.length_filter_le (fun b : Nat => !b == a) as
  have hlen : (a :: as).length = as.length + 1 := by simp
  omega

private theorem knots_pairwise (n rs) : (knots n rs).Pairwise (· < ·) := by
  unfold knots
  let L : List Nat := 0 :: n :: rs.flatMap (fun (a, b) => [min a n, min b n])
  change (L.mergeSort (fun a b => decide (a ≤ b))).eraseDups.Pairwise (· < ·)
  apply pairwise_eraseDups_sorted
  have hsorted : (L.mergeSort (fun a b => decide (a ≤ b))).Pairwise
      (fun a b => (decide (a ≤ b) : Bool) = true) := by
    apply List.pairwise_mergeSort
    · intro a b c hab hbc
      simp at hab hbc ⊢
      omega
    · intro a b
      by_cases h : a ≤ b
      · simp [h]
      · have hba : b ≤ a := by omega
        simp [h, hba]
  simpa using hsorted









private theorem knots_head_zero (n rs) : (knots n rs).head?.getD 0 = 0 := by
  let ks := knots n rs
  have hpair : ks.Pairwise (· < ·) := knots_pairwise n rs
  have h0 : 0 ∈ ks := knots_mem_zero n rs
  exact Nat.le_antisymm (head_le_mem hpair h0) (Nat.zero_le _)


private theorem knots_last_n (n rs) : (knots n rs).getLast?.getD 0 = n :=
  last_eq_of_mem_le (knots n rs) n (knots_pairwise n rs) (knots_mem_n n rs) (knots_le_n n rs)

private theorem knot_outside (ks : List Nat) (hpair : ks.Pairwise (· < ·)) :
    ∀ {x a b : Nat}, x ∈ ks → (a, b) ∈ ks.zip (ks.drop 1) → x ≤ a ∨ b ≤ x := by
  induction ks with
  | nil =>
      intro x a b hx hp
      simp at hp
  | cons y ys ih =>
      cases ys with
      | nil =>
          intro x a b hx hp
          simp at hp
      | cons z zs =>
          have htail : (z :: zs).Pairwise (· < ·) := (List.pairwise_cons.mp hpair).2
          have hyz : y < z := (List.pairwise_cons.mp hpair).1 z (by simp)
          intro x a b hx hp
          simp only [List.drop_succ_cons, List.drop_zero, List.zip_cons_cons, List.mem_cons] at hp
          rcases hp with hp | hp'
          · cases hp
            rcases List.mem_cons.mp hx with hxy | hxtail
            · subst x
              left
              exact Nat.le_refl y
            · right
              have hzle := head_le_mem htail hxtail
              simpa using hzle
          · rcases List.mem_cons.mp hx with hxy | hxtail
            · subst x
              left
              have haz := head_le_mem htail (List.of_mem_zip hp').1
              have hhead : (z :: zs).head?.getD 0 = z := by simp
              omega
            · exact ih htail hxtail hp'



private theorem endpoint_cmp_eq (n : Nat) (rs : List Span) (a b i x : Nat)
    (hp : (a, b) ∈ pieces n rs) (hi1 : a ≤ i) (hi2 : i < b)
    (hxknot : min x n ∈ knots n rs) : (x ≤ i) = (x ≤ a) := by
  have hbn : b ≤ n := piece_right_le_n n rs a b hp
  have hout := knot_outside (knots n rs) (knots_pairwise n rs) hxknot hp
  rcases hout with hxa | hbx
  · have ha_lt_n : a < n := by omega
    have hxk_lt : min x n < n := by omega
    have hxlt : x < n := by
      by_cases hlt : x < n
      · exact hlt
      · have hnx : n ≤ x := Nat.le_of_not_gt hlt
        have hxeq : min x n = n := Nat.min_eq_right hnx
        rw [hxeq] at hxk_lt
        omega
    have hxeq : min x n = x := Nat.min_eq_left (Nat.le_of_lt hxlt)
    have hxa' : x ≤ a := by omega
    have hxi' : x ≤ i := by omega
    have hi_eq : (x ≤ i) = true := by simp [hxi']
    have ha_eq : (x ≤ a) = true := by simp [hxa']
    rw [hi_eq, ha_eq]
  · have hxi_false : ¬ x ≤ i := by
      by_cases hxlt : x < n
      · have hxeq : min x n = x := Nat.min_eq_left (Nat.le_of_lt hxlt)
        omega
      · have hnx : n ≤ x := Nat.le_of_not_gt hxlt
        omega
    have hxa_false : ¬ x ≤ a := by
      by_cases hxlt : x < n
      · have hxeq : min x n = x := Nat.min_eq_left (Nat.le_of_lt hxlt)
        omega
      · have hnx : n ≤ x := Nat.le_of_not_gt hxlt
        omega
    have hi_eq : (x ≤ i) = false := by simp [hxi_false]
    have ha_eq : (x ≤ a) = false := by simp [hxa_false]
    rw [hi_eq, ha_eq]


private theorem depth_on_piece (n rs) :
    ∀ p ∈ pieces n rs, ∀ i, p.1 ≤ i → i < p.2 → depth rs i = depth rs p.1 := by
  intro p hp i hi1 hi2
  unfold depth
  congr 1
  · exact congrArg (fun z : Nat => (z : Int)) (countP_bool_eq_of_forall
      (fun r : Span => r.1 < r.2 && r.1 ≤ i)
      (fun r : Span => r.1 < r.2 && r.1 ≤ p.1) rs (by
        intro r hr
        have hcmp := endpoint_cmp_eq n rs p.1 p.2 i r.1 hp hi1 hi2
          (endpoint_in_knots n rs r hr).1
        by_cases hrd : r.1 < r.2
        · simp [hrd, hcmp]
        · simp [hrd]))
  · exact congrArg (fun z : Nat => (z : Int)) (countP_bool_eq_of_forall
      (fun r : Span => r.1 < r.2 && r.2 ≤ i)
      (fun r : Span => r.1 < r.2 && r.2 ≤ p.1) rs (by
        intro r hr
        have hcmp := endpoint_cmp_eq n rs p.1 p.2 i r.2 hp hi1 hi2
          (endpoint_in_knots n rs r hr).2
        by_cases hrd : r.1 < r.2
        · simp [hrd, hcmp]
        · simp [hrd]))

/-! ### Range partition by knots -/



private theorem pieces_flatMap_eq_range (n rs) :
    (pieces n rs).flatMap pieceRange = List.range n := by
  unfold pieces
  let ks := knots n rs
  have hpair : ks.Pairwise (· < ·) := knots_pairwise n rs
  have hhead : ks.head?.getD 0 = 0 := knots_head_zero n rs
  have hlast : ks.getLast?.getD 0 = n := knots_last_n n rs
  change (ks.zip (ks.drop 1)).flatMap pieceRange = List.range n
  rw [partition_list ks hpair, hhead, hlast]
  simp

private theorem not_blocked_eq (rs : List Span) (i : Nat) :
    (!(blocked rs i)) = (depth rs i == 0) := by
  have hdnonneg : 0 ≤ depth rs i := by
    rw [depth_eq_count_hit]
    exact Int.natCast_nonneg _
  rw [sound_SignedEndpoints rs i]
  by_cases h : depth rs i == 0
  · have hd0 : depth rs i = 0 := beq_iff_eq.mp h
    simp [hd0]
  · have hdne : depth rs i ≠ 0 := by intro he; exact h (by simp [he])
    have hdpos : 0 < depth rs i := by omega
    simp [h, hdpos]


private theorem live_decomp (n rs) :
    live n rs = ((pieces n rs).filter (fun p => !blocked rs p.1)).flatMap pieceRange := by
  unfold live
  rw [← pieces_flatMap_eq_range n rs]
  apply filter_flatMap_pieces
  intro p hp i hi
  have hib := mem_pieceRange_bounds hi
  have hdep := depth_on_piece n rs p hp i hib.1 hib.2
  rw [sound_SignedEndpoints rs i, sound_SignedEndpoints rs p.1, hdep]

/-! ### choose2 arithmetic -/


private theorem choose2_succ (n : Nat) : choose2 (n + 1) = choose2 n + n := by
  cases n with
  | zero => simp [choose2]
  | succ m =>
      unfold choose2
      simp only [Nat.add_sub_cancel_right]
      have hdA : 2 ∣ (m + 2) * (m + 1) := by
        simpa [Nat.mul_comm, Nat.add_comm, Nat.add_left_comm, Nat.add_assoc] using
          (two_dvd_mul_consec (m + 1))
      have hdB : 2 ∣ (m + 1) * m := by simpa [Nat.mul_comm] using two_dvd_mul_consec m
      have hA : 2 * (((m + 2) * (m + 1)) / 2) = (m + 2) * (m + 1) :=
        Nat.mul_div_cancel_left' hdA
      have hB : 2 * (((m + 1) * m) / 2) = (m + 1) * m :=
        Nat.mul_div_cancel_left' hdB
      have h2 : 2 * (((m + 2) * (m + 1)) / 2) =
          2 * ((((m + 1) * m) / 2) + (m + 1)) := by
        rw [hA]
        calc
          (m + 2) * (m + 1) = (m + 1) * m + 2 * (m + 1) := by
            rw [Nat.add_mul, Nat.mul_comm m (m + 1)]
          _ = 2 * (((m + 1) * m) / 2) + 2 * (m + 1) := by omega
          _ = 2 * ((((m + 1) * m) / 2) + (m + 1)) := by omega
      exact Nat.mul_right_cancel (by decide : 0 < 2) (by simpa [Nat.mul_comm] using h2)

private theorem choose2_mono {a b : Nat} (hab : a ≤ b) : choose2 a ≤ choose2 b := by
  induction b with
  | zero =>
      have ha0 : a = 0 := by omega
      subst a
      exact Nat.le_refl _
  | succ b ih =>
      by_cases h : a ≤ b
      · have ih' := ih h
        rw [choose2_succ]
        omega
      · have haeq : a = b + 1 := by omega
        subst a
        exact Nat.le_refl _

private theorem sum_pieceRange_len (a d : Nat) :
    (pieceRange (a, a + d)).sum = choose2 (a + d) - choose2 a := by
  induction d with
  | zero => simp [pieceRange, choose2]
  | succ d ih =>
      rw [show a + (d + 1) = (a + d) + 1 by omega]
      have hstep : pieceRange (a, (a + d) + 1) = pieceRange (a, a + d) ++ [a + d] := by
        unfold pieceRange
        rw [show (a + d + 1) - a = d + 1 by omega, List.range_succ, List.map_append]
        simp
      rw [hstep, List.sum_append, ih, choose2_succ]
      simp only [List.sum_singleton]
      have hmono : choose2 a ≤ choose2 (a + d) := choose2_mono (by omega)
      rw [Nat.sub_add_comm hmono]

private theorem sum_pieceRange (a b : Nat) :
    (pieceRange (a, b)).sum = choose2 b - choose2 a := by
  by_cases hab : a ≤ b
  · have h := sum_pieceRange_len a (b - a)
    have hb : a + (b - a) = b := Nat.add_sub_of_le hab
    simpa [hb] using h
  · have hba : b ≤ a := Nat.le_of_not_ge hab
    have hz : b - a = 0 := Nat.sub_eq_zero_of_le hba
    have hc : choose2 b ≤ choose2 a := choose2_mono hba
    simp [pieceRange, hz, Nat.sub_eq_zero_of_le hc]


private theorem sum_flatMap_pieceRange (ps : List (Nat × Nat)) :
    (ps.flatMap pieceRange).sum = (ps.map (fun p => choose2 p.2 - choose2 p.1)).sum := by
  induction ps with
  | nil => simp
  | cons p ps ih =>
      rcases p with ⟨a, b⟩
      simp [ih, sum_pieceRange]

/-! ### Footer runs -/

theorem sound_FooterRuns : FooterRuns.Goal := by
  intro n rs
  dsimp only
  let gaps := (pieces n rs).filter (fun p => depth rs p.1 == 0)
  change ((live n rs).length, (live n rs).sum) =
    ((gaps.map (fun p => p.2 - p.1)).sum,
     (gaps.map (fun p => choose2 p.2 - choose2 p.1)).sum)
  have hg : gaps = (pieces n rs).filter (fun p => !blocked rs p.1) := by
    dsimp [gaps]
    apply List.filter_congr
    intro p hp
    exact (not_blocked_eq rs p.1).symm
  rw [live_decomp n rs]
  rw [Prod.mk.injEq]
  constructor
  · simpa [hg] using length_flatMap_pieceRange gaps
  · simpa [hg] using sum_flatMap_pieceRange gaps

/-! ### Selecting a live row -/

private theorem pieceRange_get (a b k : Nat) :
    (pieceRange (a, b))[k]? = if k < b - a then some (a + k) else none := by
  by_cases h : k < b - a <;> simp [pieceRange, h]

private theorem seek_pieces (ps : List (Nat × Nat)) (k : Nat) :
    seek ps k = (ps.flatMap pieceRange)[k]? := by
  induction ps generalizing k with
  | nil => simp [seek]
  | cons p ps ih =>
      rcases p with ⟨a, b⟩
      change (if k < b - a then some (a + k) else seek ps (k - (b - a))) =
        (((a, b) :: ps).flatMap pieceRange)[k]?
      simp only [List.flatMap_cons]
      rw [List.getElem?_append]
      have hlen : (pieceRange (a, b)).length = b - a := by simp [pieceRange]
      rw [hlen, pieceRange_get]
      by_cases hk : k < b - a
      · simp [hk]
      · simpa [hk] using ih (k - (b - a))

theorem sound_LiveSelect : LiveSelect.Goal := by
  intro n rs k
  rw [live_decomp n rs]
  exact seek_pieces ((pieces n rs).filter (fun p => !blocked rs p.1)) k

end TinylambOpt.ResearchProofs.Atlas.SnapshotMaintenance.IntervalDeletes
