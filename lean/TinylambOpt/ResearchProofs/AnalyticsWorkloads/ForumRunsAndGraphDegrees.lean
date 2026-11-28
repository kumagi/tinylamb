import TinylambOpt.ResearchProofs.SharedPairs.Pair_9437730d5b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_228537a8db
import TinylambOpt.ResearchProofs.SharedPairs.Pair_70a625d18c
import TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights

/-!
These models describe plan alternatives for analytical SQL, with row multiplicity and
aggregate state made explicit.

Proved

- `ActiveFriends` — `∀ es active country, let (groups,reads) := pull (index es) active
  groups.getD country 0 = (es.flatMap (fun (person,c) => (active.filter (· ==
  person)).map fun _ => c)).count country ∧ reads = (es.countP fun e =>
  active.contains e.1) ∧ reads ≤ es.length`
- `DirectoryDegree` — `∀ es width ps label, (∀ e ∈ es, e.1 < width) → degreeAvg
  (offsets es width) ps label = summarize (ps.flatMap fun (id,c,age) => if c == label
  then (es.filter (fun e => e.1 == id)).map (fun _ => age) else [])`
- `ForumRuns` — `∀ members rows key, let (groups,reads) := carried members rows
  groups.getD key zero = summarize (rows.flatMap fun (f,y,v) => if (f,y) == key then
  List.replicate (members f) v else []) ∧ reads = (rows.zipIdx.countP fun (r,i) => i
  == 0 || (rows[i-1]?.map Prod.fst) != some r.1)`
- `ForwardReplies` — `∀ rs year, (rs.map Reply.id).Nodup → (rs.foldl arrive
  {}).groups.getD year zero = replyRef rs year`
- `LateForumWeight` — `∀ fs ms k, afterGrouping fs ms k = summarize (fs.flatMap fun f
  => if f != k then [] else (ms.filter (fun m => m.forum == some f && m.year == 2012
  && m.parent.isSome)).map ForumMessage.score)`
-/

namespace TinylambOpt.ResearchProofs.AnalyticsWorkloads.ForumRunsAndGraphDegrees
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9437730d5b.V1 (Inv arrive_getD_erase_ne arrive_groups_none_known arrive_groups_none_none arrive_groups_notpos_none arrive_groups_notpos_wait arrive_groups_wait_known arrive_groups_wait_none arrive_inv arrive_inv_groups arrive_inv_pending arrive_pending_known arrive_pending_of_none arrive_pending_of_notpos arrive_pending_unknown carried_eq carried_groups_aux carried_probes_fold carryStep credit_groups_getD credit_pending credit_years deg degreeAvg_fold foldl_summarize histogram_allPos histogram_filter_eq_self_of_not_mem histogram_getD_nat histogram_getD_nat2 histogram_toList_cons_perm histogram_toList_erase_perm histogram_toList_mem insert_getD_ne inv_empty inv_foldl_aux kids_sum lateForumWeight_aux mem_histogram_of_count_pos not_mem_histogram_of_not_count_pos offsets_diff offsets_get offsets_list_get pendP pendP_append_fresh pendP_append_mem pendP_append_self plus_assoc plus_comm plus_right_comm plus_swap_middle plus_zero_left plus_zero_right pref pref_succ pull_eq_feed pull_fold_getD refP refP_append_aux refP_eq_replyRef refRuns refRuns_cons refRuns_nil step_getD summarize_append summarize_cnt summarize_flatMap_concat summarize_flatMap_single_find summarize_nil summarize_nil_of_pos_zero summarize_replicate summarize_singleton wait_sum_none wait_sum_some weighted_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_228537a8db.V1 (index_getD_count index_getD_length)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70a625d18c.V1 (allPos_foldl_hist any_id_eq_false_of_not_mem any_id_eq_iff_mem_map any_id_false_of_not_mem arrive_inv_years arrive_years beq_comm_nat beq_false_symm block cons_getElem_map_fst countP_congr countP_map countP_or_disjoint count_flatMap_add_head count_flatMap_flip count_map_fst count_of_mem_nodup count_pos_of_mem feed feed_getD filter_key_eq filter_key_eq_left filter_key_eq_single filter_map_const_eq_replicate find_append_single find_none_of_not_mem find_some_mem find_some_of_mem flatMap_congr flatMap_count_congr flatMap_length_congr flatMap_nil_eq_nil flatlen_eraseDups_perm flatlen_perm fold_getD_eq fold_snd_eq histogram_getD_general_nat index_getD_general_count index_getD_general_length kids kids_append map_const_sum mem_foldl_hist nodup_filter nodup_flatMap_filter_length passes pendList pendList_append pos probeAux probeAux_cons probeAux_none probeFold_aux range_eq_rng ref_terms_append rng rng_true_iff toList_nodup toList_value wOf wcount wcount_cons wcount_perm weighted_fold_getD years_insert_get_ne zipIdx_add)

open TinylambOpt.ResearchGoals.AnalyticsWorkloads
open TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights
open TinylambOpt.ResearchGoals.RecursiveDelta (index)






















private theorem nodup_eraseDups : ∀ l : List Nat, l.eraseDups.Nodup
  | [] => by simp
  | a :: as => by
      rw [List.eraseDups_cons]
      simp only [List.nodup_cons]
      constructor
      · simp
      · exact nodup_eraseDups (as.filter fun b => !b == a)
termination_by l => l.length
decreasing_by
  have hle : (List.filter (fun b => !b == a) as).length ≤ as.length := List.length_filter_le _ _
  simp only [List.length_cons]
  omega


private theorem perm_eraseDups_cons_of_mem (x : Nat) {as : List Nat} (h : x ∈ as) :
    List.Perm (x :: as).eraseDups as.eraseDups := by
  rw [List.perm_iff_count]
  intro a
  by_cases ha : a ∈ as
  · have h1 : a ∈ (x :: as).eraseDups := by simp [ha]
    have h2 : a ∈ as.eraseDups := by simp [ha]
    rw [count_of_mem_nodup (nodup_eraseDups (x :: as)) h1,
      count_of_mem_nodup (nodup_eraseDups as) h2]
  · have hax : a ≠ x := by
      intro heq
      exact ha (by simpa [heq] using h)
    have h1 : a ∉ (x :: as).eraseDups := by simp [hax, ha]
    have h2 : a ∉ as.eraseDups := by simp [ha]
    rw [List.count_eq_zero_of_not_mem h1, List.count_eq_zero_of_not_mem h2]















private theorem pull_fold_snd (incoming : Std.HashMap Nat (List Nat)) (xs : List Nat)
    (m : Std.HashMap Nat Nat) (N : Nat) :
    ((histogram xs).toList.foldl (feed incoming) (m, N)).2 =
      N + (xs.eraseDups.flatMap (fun x => incoming.getD x [])).length := by
  induction xs generalizing m N with
  | nil => simp [histogram]
  | cons x xs ih =>
      let c := xs.count x
      let B := incoming.getD x []
      let L := (histogram xs).toList
      let Lx := L.filter (fun p => !(x == p.1))
      have hperm := histogram_toList_cons_perm x xs
      have hperm' : List.Perm (histogram (x :: xs)).toList ((x, c + 1) :: Lx) := by
        simpa [c, L, Lx] using hperm
      rw [fold_snd_eq, flatlen_perm incoming hperm']
      change N + (((x, c + 1) :: Lx).flatMap (fun p => incoming.getD p.1 [])).length =
        N + ((x :: xs).eraseDups.flatMap (fun y => incoming.getD y [])).length
      simp only [List.flatMap_cons, List.length_cons]
      have hih := ih m N
      rw [fold_snd_eq] at hih
      change N + (L.flatMap (fun p => incoming.getD p.1 [])).length =
        N + (xs.eraseDups.flatMap (fun y => incoming.getD y [])).length at hih
      have hlenL : (L.flatMap (fun p => incoming.getD p.1 [])).length =
          (xs.eraseDups.flatMap (fun y => incoming.getD y [])).length := by omega
      by_cases hx : x ∈ xs
      · have hpermL := histogram_toList_erase_perm x xs hx
        have hpermL' : List.Perm L ((x, c) :: Lx) := by simpa [L, Lx, c] using hpermL
        have hlenperm := flatlen_perm incoming hpermL'
        change (L.flatMap (fun p => incoming.getD p.1 [])).length =
          (((x, c) :: Lx).flatMap (fun p => incoming.getD p.1 [])).length at hlenperm
        simp only [List.flatMap_cons, List.length_cons] at hlenperm
        have hlenLx : (Lx.flatMap (fun p => incoming.getD p.1 [])).length + B.length =
            (L.flatMap (fun p => incoming.getD p.1 [])).length := by
          rw [hlenperm]
          simp [B, Nat.add_comm, Nat.add_assoc]
        have hdp := perm_eraseDups_cons_of_mem x hx
        have hlendp := flatlen_eraseDups_perm incoming hdp
        change ((x :: xs).eraseDups.flatMap (fun y => incoming.getD y [])).length =
          (xs.eraseDups.flatMap (fun y => incoming.getD y [])).length at hlendp
        rw [hlendp]
        rw [← hlenL, ← hlenLx]
        simp [B, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]
      · have hfilter := histogram_filter_eq_self_of_not_mem x xs hx
        have hLx_eq : Lx = L := by simpa [L, Lx] using hfilter
        have hfilterxs : (xs.filter fun b => !b == x) = xs := by
          apply List.filter_eq_self.mpr
          intro b hb
          by_cases hbxe : b == x
          · have heq : b = x := by simpa using hbxe
            exact (hx (by simpa [heq] using hb)).elim
          · simpa using hbxe
        have herase : (x :: xs).eraseDups = x :: xs.eraseDups := by
          rw [List.eraseDups_cons, hfilterxs]
        rw [herase, List.flatMap_cons]
        simp only [List.length_append]
        rw [hLx_eq, hlenL]












private theorem reads_eq_countP (es : List Edge) (active : List Nat) :
    (active.eraseDups.flatMap (fun x => (index es).getD x [])).length =
      es.countP (fun e => active.contains e.1) := by
  have hflat : (active.eraseDups.flatMap (fun x => (index es).getD x [])).length =
      (active.eraseDups.flatMap (fun x => es.filter (fun e => e.1 == x))).length := by
    exact flatMap_length_congr (active.eraseDups)
      (fun x => (index es).getD x []) (fun x => es.filter (fun e => e.1 == x))
      (by intro x hx; rw [index_getD_length es x]; simp)
  rw [hflat]
  have hnodes : active.eraseDups.Nodup := nodup_eraseDups active
  rw [nodup_flatMap_filter_length active.eraseDups hnodes es]
  apply List.countP_congr
  intro e he
  simp

theorem ActiveFriends_sound :
    TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights.ActiveFriends.Goal := by
  intro es active country
  rw [pull_eq_feed]
  constructor
  · rw [pull_fold_getD]
    simp only [Std.HashMap.getD_empty, Nat.zero_add]
    rw [show (active.flatMap (fun x => (index es).getD x [])).count country =
        (es.flatMap (fun (person, c) => (active.filter (fun x => x == person)).map fun _ => c)).count country by
      have hflat : (active.flatMap (fun x => (index es).getD x [])).count country =
          (active.flatMap (fun x => (es.filter fun e => e.1 == x).map Prod.snd)).count country := by
        exact flatMap_count_congr active
          (fun x => (index es).getD x []) (fun x => (es.filter fun e => e.1 == x).map Prod.snd) country
          (by intro x hx; exact index_getD_count es x country)
      rw [hflat]
      exact count_flatMap_flip es active country]
  · constructor
    · rw [pull_fold_snd]
      simp only [Nat.zero_add]
      exact reads_eq_countP es active
    · rw [pull_fold_snd]
      simp only [Nat.zero_add]
      rw [reads_eq_countP]
      exact List.countP_le_length

-- L2 -----------------------------------------------------------------------




















theorem ForumRuns_sound :
    TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights.ForumRuns.Goal := by
  intro members rows key
  rw [carried_eq]
  constructor
  · dsimp
    rw [carried_groups_aux members rows key ({} : Std.HashMap (Nat × Int) Totals) none 0 0]
    · simp [Std.HashMap.getD_empty, plus_zero_left, refRuns]
    · simp [wOf]
  · dsimp
    rw [carried_probes_fold]
    rw [probeFold_aux none rows 0, probeAux_none]
    simp




theorem LateForumWeight_sound :
    TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights.LateForumWeight.Goal := by
  intro fs ms k
  unfold afterGrouping
  change (let a := summarize (block ms k)
      (⟨a.cnt * fs.count k, a.nn * fs.count k, a.sum * fs.count k⟩ : Totals)) = _
  rw [← lateForumWeight_aux]
  rfl

-- L5 -----------------------------------------------------------------------












theorem DirectoryDegree_sound :
    TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights.DirectoryDegree.Goal := by
  intro es width ps label hall
  unfold degreeAvg
  rw [degreeAvg_fold]
  simp only [plus_zero_left]
  congr 1
  induction ps with
  | nil => simp
  | cons p ps ih =>
      rcases p with ⟨id, c, age⟩
      simp only [List.flatMap_cons]
      by_cases hcl : c == label
      · rw [if_pos hcl, if_pos hcl, ih, offsets_diff es width id hall,
          filter_map_const_eq_replicate]
      · rw [if_neg hcl, if_neg hcl, ih]

-- L3 -----------------------------------------------------------------------






























































theorem ForwardReplies_sound :
    TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights.ForwardReplies.Goal := by
  intro rs year hnd
  have hi : Inv rs (rs.foldl arrive {}) := by
    simpa using inv_foldl_aux [] rs ({} : State) (by simpa using hnd) inv_empty
  rcases hi with ⟨_, _, hGroups⟩
  rw [hGroups year, refP_eq_replyRef]

end TinylambOpt.ResearchProofs.AnalyticsWorkloads.ForumRunsAndGraphDegrees
