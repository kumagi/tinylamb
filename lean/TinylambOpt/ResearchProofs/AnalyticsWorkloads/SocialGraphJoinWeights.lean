import TinylambOpt.ResearchProofs.SharedPairs.Pair_9437730d5b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_228537a8db
import TinylambOpt.ResearchProofs.SharedPairs.Pair_70a625d18c
import TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights

open TinylambOpt.ResearchProofs.SharedPairs.Pair_9437730d5b.V1 (Inv arrive_getD_erase_ne arrive_groups_none_known arrive_groups_none_none arrive_groups_notpos_none arrive_groups_notpos_wait arrive_groups_wait_known arrive_groups_wait_none arrive_pending_known arrive_pending_of_none arrive_pending_of_notpos arrive_pending_unknown carried_eq carried_probes_fold carryStep credit_groups_getD credit_pending credit_years deg histogram_allPos histogram_filter_eq_self_of_not_mem histogram_getD_nat histogram_getD_nat2 histogram_toList_cons_perm histogram_toList_erase_perm histogram_toList_mem insert_getD_ne inv_empty mem_histogram_of_count_pos not_mem_histogram_of_not_count_pos offsets_get offsets_list_get pendP pendP_append_mem pendP_append_self plus_assoc plus_comm plus_swap_middle plus_zero_left plus_zero_right pref pull_eq_feed pull_fold_getD refP refP_eq_replyRef refRuns refRuns_nil summarize_nil summarize_singleton wait_sum_none wait_sum_some weighted_zero)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_228537a8db.V1 (index_getD_count index_getD_length)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_70a625d18c.V1 (allPos_foldl_hist any_id_eq_false_of_not_mem any_id_eq_iff_mem_map any_id_false_of_not_mem arrive_inv_years arrive_years beq_comm_nat beq_false_symm block cons_getElem_map_fst countP_congr countP_map countP_or_disjoint count_flatMap_add_head count_flatMap_flip count_map_fst count_of_mem_nodup count_pos_of_mem feed feed_getD filter_key_eq filter_key_eq_left filter_key_eq_single filter_map_const_eq_replicate find_append_single find_none_of_not_mem find_some_mem find_some_of_mem flatMap_congr flatMap_count_congr flatMap_length_congr flatMap_nil_eq_nil flatlen_eraseDups_perm flatlen_perm fold_getD_eq fold_snd_eq histogram_getD_general_nat index_getD_general_count index_getD_general_length kids kids_append map_const_sum mem_foldl_hist nodup_filter nodup_flatMap_filter_length passes pendList pendList_append pos probeAux probeAux_cons probeAux_none probeFold_aux range_eq_rng ref_terms_append rng rng_true_iff toList_nodup toList_value wOf wcount wcount_cons wcount_perm weighted_fold_getD years_insert_get_ne zipIdx_add)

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

namespace TinylambOpt.ResearchProofs.AnalyticsWorkloads.SocialGraphJoinWeights

open TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights
open TinylambOpt.ResearchGoals.AnalyticsWorkloads

/-! ## Shared `Totals` algebra -/

private theorem plus_comm (a b : Totals) : plus a b = plus b a := by
  cases a; cases b; simp [plus]; omega

private theorem plus_assoc (a b c : Totals) : plus (plus a b) c = plus a (plus b c) := by
  cases a; cases b; cases c; simp [plus]; omega

private theorem plus_zero (a : Totals) : plus a zero = a := by
  cases a; simp [plus, zero]

private theorem zero_plus (a : Totals) : plus zero a = a := by
  cases a; simp [plus, zero]

private theorem weighted_zero (v : Option Int) : weighted 0 v = zero := by
  simp [weighted, zero]

/-! ## `summarize` fold lemmas -/

/-- Folding the per-element `weighted 1` step from an arbitrary `Totals`
    accumulator yields `plus` of that accumulator and the `summarize` fold. -/
private theorem foldl_summarize_step (st : Totals) (xs : List (Option Int)) :
    xs.foldl (fun a v => plus a (weighted 1 v)) st = plus st (summarize xs) := by
  induction xs generalizing st with
  | nil => exact (plus_zero st).symm
  | cons v xs ih =>
      show xs.foldl (fun a v => plus a (weighted 1 v)) (plus st (weighted 1 v)) =
        plus st (summarize (v :: xs))
      have hcons : summarize (v :: xs) =
          xs.foldl (fun a v => plus a (weighted 1 v)) (weighted 1 v) := by
        show (v :: xs).foldl (fun a v => plus a (weighted 1 v)) zero = _
        rw [List.foldl_cons]
        show xs.foldl (fun a v => plus a (weighted 1 v)) (plus zero (weighted 1 v)) = _
        rw [zero_plus]
      rw [hcons, ih (plus st (weighted 1 v)), ih (weighted 1 v)]
      exact plus_assoc _ _ _

private theorem summarize_cons (v : Option Int) (xs : List (Option Int)) :
    summarize (v :: xs) = plus (weighted 1 v) (summarize xs) := by
  show (v :: xs).foldl (fun a v => plus a (weighted 1 v)) zero = _
  rw [List.foldl_cons]
  show xs.foldl (fun a v => plus a (weighted 1 v)) (plus zero (weighted 1 v)) = _
  rw [zero_plus]
  exact foldl_summarize_step (weighted 1 v) xs

/-! ## `summarize` component characterization -/

private def nnCount : List (Option Int) → Nat
  | [] => 0
  | none :: xs => nnCount xs
  | some _ :: xs => nnCount xs + 1

private def nnSum : List (Option Int) → Int
  | [] => 0
  | none :: xs => nnSum xs
  | some v :: xs => v + nnSum xs

private theorem nnCount_append (l₁ l₂ : List (Option Int)) :
    nnCount (l₁ ++ l₂) = nnCount l₁ + nnCount l₂ := by
  induction l₁ with
  | nil => simp [nnCount]
  | cons v xs ih =>
      cases v <;> simp [nnCount, ih] <;> omega

private theorem nnSum_append (l₁ l₂ : List (Option Int)) :
    nnSum (l₁ ++ l₂) = nnSum l₁ + nnSum l₂ := by
  induction l₁ with
  | nil => simp [nnSum]
  | cons v xs ih =>
      cases v <;> simp [nnSum, ih] <;> omega

private theorem nnCount_replicate (v : Option Int) (n : Nat) :
    nnCount (List.replicate n v) = if v.isSome = true then n else 0 := by
  induction n with
  | zero => simp [nnCount]
  | succ n ih =>
      rw [List.replicate_succ]
      cases v <;> simp [nnCount, ih] <;> omega

private theorem nnSum_replicate (v : Option Int) (n : Nat) :
    nnSum (List.replicate n v) = (n : Int) * v.getD 0 := by
  induction n with
  | zero => simp [nnSum]
  | succ n ih =>
      rw [List.replicate_succ]
      cases v with
      | none => simp [nnSum, ih]
      | some x =>
          simp only [nnSum, Option.getD_some]
          rw [ih]
          simp only [Option.getD_some]
          have hcast : ((n + 1 : Nat) : Int) = (n : Int) + 1 := by simp
          rw [hcast, Int.add_mul, Int.one_mul]
          omega

private theorem summarize_eq (xs : List (Option Int)) :
    summarize xs = ⟨xs.length, nnCount xs, nnSum xs⟩ := by
  induction xs with
  | nil => rfl
  | cons v xs ih =>
      rw [summarize_cons, ih]
      cases v <;> simp [weighted, plus, nnCount, nnSum] <;> omega

private theorem summarize_append (l₁ l₂ : List (Option Int)) :
    summarize (l₁ ++ l₂) = plus (summarize l₁) (summarize l₂) := by
  show (l₁ ++ l₂).foldl (fun a v => plus a (weighted 1 v)) zero = _
  rw [List.foldl_append]
  exact foldl_summarize_step (summarize l₁) l₂

/-- `summarize` of `n` concatenated copies of `S` scales each component by `n`. -/
private theorem summarize_flatten_replicate (S : List (Option Int)) (n : Nat) :
    summarize ((List.replicate n S).flatten) =
      ⟨(summarize S).cnt * n, (summarize S).nn * n, (summarize S).sum * (n : Int)⟩ := by
  induction n with
  | zero => simp [summarize, zero]
  | succ n ih =>
      rw [List.replicate_succ, List.flatten_cons, summarize_append, ih]
      simp only [plus, TinylambOpt.ResearchGoals.BilateralEagerAggJoinPushdown.PreAgg.mk.injEq]
      refine ⟨?_, ?_, ?_⟩
      · have h : (summarize S).cnt * (n + 1) = (summarize S).cnt * n + (summarize S).cnt := by
          rw [Nat.mul_add, Nat.mul_one]
        omega
      · have h : (summarize S).nn * (n + 1) = (summarize S).nn * n + (summarize S).nn := by
          rw [Nat.mul_add, Nat.mul_one]
        omega
      · have hcast : ((n + 1 : Nat) : Int) = (n : Int) + 1 := by simp
        rw [hcast, Int.mul_add, Int.mul_one]
        omega

/-- The reference side of L4: `flatMap` over forum ids emits the filtered score
    list once per occurrence of `k` in `fs`. -/
private theorem lateForum_flatMap (fs : List Nat) (ms : List ForumMessage) (k : Nat) :
    fs.flatMap (fun f => if f != k then [] else
        (ms.filter fun m => m.forum == some f && m.year == 2012 && m.parent.isSome).map
          ForumMessage.score)
      = (List.replicate (fs.count k)
          ((ms.filter fun m => m.forum == some k && m.year == 2012 &&
            m.parent.isSome).map ForumMessage.score)).flatten := by
  induction fs with
  | nil => simp
  | cons f fs ih =>
      rw [List.flatMap_cons, ih, List.count_cons]
      cases h : f == k
      · -- `f == k` is `false`: `f != k` holds, so the head contributes `[]`.
        rw [bne_eq, h]
        simp
      · -- `f == k` is `true`: `S_f` collapses to `S_k`.
        have hfk : f = k := beq_iff_eq.mp h
        rw [bne_eq, h, hfk]
        simp [List.replicate_succ, List.flatten_cons]

theorem sound_LateForumWeight : LateForumWeight.Goal := by
  intro fs ms k
  rw [lateForum_flatMap fs ms k, summarize_flatten_replicate]
  rfl

/-! ## L5: directory offsets and degree -/

private theorem nnCount_map_const {α : Type} (l : List α) (v : Option Int) :
    nnCount (l.map fun _ => v) = if v.isSome = true then l.length else 0 := by
  induction l with
  | nil => simp [nnCount]
  | cons a l ih =>
      cases v <;> simp [nnCount, ih, List.length_cons] <;> omega

private theorem nnSum_map_const {α : Type} (l : List α) (v : Option Int) :
    nnSum (l.map fun _ => v) = (l.length : Int) * v.getD 0 := by
  induction l with
  | nil => simp [nnSum]
  | cons a l ih =>
      cases v with
      | none => simp [nnSum, ih]
      | some x =>
          simp only [List.map_cons, nnSum, Option.getD_some]
          rw [ih]
          simp only [Option.getD_some, List.length_cons]
          have hcast : ((l.length + 1 : Nat) : Int) = (l.length : Int) + 1 := by simp
          rw [hcast, Int.add_mul, Int.one_mul]
          omega

/-- `summarize` of a constant-mapped list is `weighted` by the source length. -/
private theorem summarize_map_const {α : Type} (l : List α) (v : Option Int) :
    summarize (l.map fun _ => v) = weighted l.length v := by
  rw [summarize_eq, List.length_map, nnCount_map_const, nnSum_map_const]
  cases v <;> simp [weighted]

/-- Generalized `histogram` fold: inserting `+1` per element accumulates the
    `count` of each key on top of the initial map's `getD`. -/
private theorem histogram_foldl_getD {α : Type} [BEq α] [LawfulBEq α] [Hashable α]
    [EquivBEq α] [LawfulHashable α] (m : Std.HashMap α Nat) (xs : List α) (a : α) :
    (xs.foldl (fun m x => m.insert x (m.getD x 0 + 1)) m).getD a 0 =
      m.getD a 0 + xs.count a := by
  induction xs generalizing m with
  | nil => simp
  | cons y xs ih =>
      rw [List.foldl_cons]
      rw [List.count_cons, ih]
      rw [Std.HashMap.getD_insert]
      cases h : y == a
      · simp <;> omega
      · have hya : y = a := beq_iff_eq.mp h
        rw [hya]
        simp <;> omega

private theorem histogram_getD {α : Type} [BEq α] [LawfulBEq α] [Hashable α]
    [EquivBEq α] [LawfulHashable α] (xs : List α) (a : α) :
    (histogram xs).getD a 0 = xs.count a := by
  show ((xs.foldl (fun m x => m.insert x (m.getD x 0 + 1))
      ({} : Std.HashMap α Nat)).getD a 0) = xs.count a
  rw [histogram_foldl_getD]
  simp

/-- The number of edges whose source is `id` equals the filter length. -/
private theorem map_fst_count_eq_filter_length (es : List Edge) (id : Nat) :
    (es.map Prod.fst).count id = (es.filter fun e => e.1 == id).length := by
  rw [List.count_eq_countP, List.countP_map, List.countP_eq_length_filter]
  congr 1

/-- Element `i` of `scanl f b l` is the `foldl` of `f` over `take i l`
    (and `none` beyond `l.length`). -/
private theorem scanl_getElem? {β α : Type} (f : β → α → β) (b : β) (l : List α)
    (i : Nat) :
    (l.scanl f b)[i]? = if i ≤ l.length then some ((l.take i).foldl f b) else none := by
  induction l generalizing b i with
  | nil =>
      rw [List.scanl_nil]
      cases i <;> simp
  | cons a l ih =>
      rw [List.scanl_cons]
      cases i with
      | zero => simp
      | succ i =>
          rw [List.getElem?_cons_succ, ih (f b a) i]
          by_cases h : i ≤ l.length
          · have h2 : i + 1 ≤ (a :: l).length := by
              simp only [List.length_cons]; omega
            rw [if_pos h, if_pos h2]
            simp only [Option.some.injEq]
            rw [List.take_succ_cons, List.foldl_cons]
          · have h2 : ¬ i + 1 ≤ (a :: l).length := by
              simp only [List.length_cons]; omega
            rw [if_neg h, if_neg h2]

/-- Prefix sum of per-index degree counts along `range j`. -/
private def degRun (degree : Std.HashMap Nat Nat) (j : Nat) : Nat :=
  (List.range j).foldl (fun acc i => acc + degree.getD i 0) 0

private theorem degRun_succ (degree : Std.HashMap Nat Nat) (i : Nat) :
    degRun degree (i + 1) = degRun degree i + degree.getD i 0 := by
  show degRun degree (Nat.succ i) = _
  unfold degRun
  rw [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]

/-- `offsets` entry `j` is the degree prefix sum `degRun j` for `j ≤ width`,
    and `0` (missing) beyond. -/
private theorem offsets_apply (es : List Edge) (width j : Nat) :
    (offsets es width)[j]?.getD 0 =
      if j ≤ width then degRun (histogram (es.map Prod.fst)) j else 0 := by
  show (((List.range width).scanl
      (fun n i => n + (histogram (es.map Prod.fst)).getD i 0) 0).toArray)[j]?.getD 0 = _
  rw [List.getElem?_toArray, scanl_getElem?]
  simp only [List.length_range]
  by_cases h : j ≤ width
  · rw [if_pos h, Option.getD_some, if_pos h]
    have htake : (List.range width).take j = List.range j := by
      rw [List.take_range, Nat.min_eq_left h]
    rw [htake]
    rfl
  · rw [if_neg h, Option.getD_none, if_neg h]

/-- Adjacent offset entries differ by the source-degree count inside `width`,
    and by `0` at or beyond `width`. -/
private theorem offsets_diff (es : List Edge) (width i : Nat)
    (hw : ∀ e ∈ es, e.1 < width) :
    (offsets es width)[i+1]?.getD 0 - (offsets es width)[i]?.getD 0 =
      if i < width then (histogram (es.map Prod.fst)).getD i 0 else 0 := by
  by_cases h : i < width
  · have hi : i ≤ width := by omega
    have hi1 : i + 1 ≤ width := by omega
    rw [offsets_apply es width (i+1), offsets_apply es width i]
    rw [if_pos hi1, if_pos hi, degRun_succ, if_pos h]
    omega
  · have hi1 : ¬ i + 1 ≤ width := by omega
    rw [offsets_apply es width (i+1), if_neg hi1, if_neg h]
    exact Nat.zero_sub _

/-- The resident weight equals the reference `summarize` of replicated ages. -/
private theorem degreeElem_eq (es : List Edge) (width i : Nat) (age : Option Int)
    (hw : ∀ e ∈ es, e.1 < width) :
    weighted ((offsets es width)[i+1]?.getD 0 - (offsets es width)[i]?.getD 0) age =
      summarize ((es.filter (fun e => e.1 == i)).map (fun _ => age)) := by
  have hlen : (offsets es width)[i+1]?.getD 0 - (offsets es width)[i]?.getD 0
      = (es.filter (fun e => e.1 == i)).length := by
    rw [offsets_diff es width i hw]
    by_cases h : i < width
    · rw [if_pos h, histogram_getD]
      exact map_fst_count_eq_filter_length es i
    · rw [if_neg h]
      symm
      have : es.filter (fun e => e.1 == i) = [] := by
        rw [List.filter_eq_nil_iff]
        intro e he
        have hlt := hw e he
        have hne : e.1 ≠ i := by omega
        simp only [beq_iff_eq]
        exact hne
      simp [this]
  rw [summarize_map_const, hlen]

/-- The resident fold accumulates `plus` of each element's reference
    contribution. -/
private theorem degreeAvg_fold (es : List Edge) (width : Nat) (label : String)
    (hw : ∀ e ∈ es, e.1 < width) (ps : List Resident) :
    ∀ st : Totals,
      ps.foldl (fun st (i,c,age) => if c != label then st else
          plus st (weighted ((offsets es width)[i+1]?.getD 0 -
            (offsets es width)[i]?.getD 0) age)) st
        = plus st (summarize (ps.flatMap fun (id,c,age) =>
            if c == label then (es.filter (fun e => e.1 == id)).map
              (fun _ => age) else [])) := by
  induction ps with
  | nil =>
      intro st
      exact (plus_zero st).symm
  | cons p ps ih =>
      intro st
      obtain ⟨i, c, age⟩ := p
      rw [List.foldl_cons, List.flatMap_cons, summarize_append]
      dsimp only
      rw [ih]
      -- goal: plus (if c != label then st else plus st W) S
      --     = plus st (plus (summarize (if c == label then maplist else [])) S)
      have hgsum : summarize (if c == label then
            (es.filter (fun e => e.1 == i)).map (fun _ => age) else []) =
          if c == label then
            weighted ((offsets es width)[i+1]?.getD 0 -
              (offsets es width)[i]?.getD 0) age else zero := by
        by_cases hc : c == label
        · rw [if_pos hc, if_pos hc]
          exact (degreeElem_eq es width i age hw).symm
        · rw [if_neg hc, if_neg hc]
          rfl
      have helem : (if c != label then st else
            plus st (weighted ((offsets es width)[i+1]?.getD 0 -
              (offsets es width)[i]?.getD 0) age)) =
          plus st (if c == label then
            weighted ((offsets es width)[i+1]?.getD 0 -
              (offsets es width)[i]?.getD 0) age else zero) := by
        rw [bne_eq]
        cases hc : c == label <;> simp [hc, plus_zero]
      rw [helem, hgsum]
      exact plus_assoc _ _ _

theorem sound_DirectoryDegree : DirectoryDegree.Goal := by
  intro es width ps label hw
  unfold degreeAvg
  have h := degreeAvg_fold es width label hw ps zero
  rw [zero_plus] at h
  exact h

/-! ## L2: carried run weights and probe counts -/

/-- The `carried` fold step, named. -/
private def carriedStep (members : Nat → Nat)
    (state : Option Nat × Nat × Std.HashMap (Nat × Int) Totals × Nat)
    (r : Message) : Option Nat × Nat × Std.HashMap (Nat × Int) Totals × Nat :=
  let (prev, w, st, n) := state
  let (f, y, v) := r
  let same := prev == some f
  let weight := if same then w else members f
  let updated := if weight == 0 then st else
    st.insert (f, y) (plus (st.getD (f, y) zero) (weighted weight v))
  (some f, weight, updated, n + (!same).toNat)

private def carriedInit : Option Nat × Nat × Std.HashMap (Nat × Int) Totals × Nat :=
  (none, 0, {}, 0)

private theorem carried_fst (members : Nat → Nat) (rows : List Message) :
    (carried members rows).1 =
      (rows.foldl (carriedStep members) carriedInit).2.2.1 := rfl

private theorem carried_snd (members : Nat → Nat) (rows : List Message) :
    (carried members rows).2 =
      (rows.foldl (carriedStep members) carriedInit).2.2.2 := rfl

/-- `carried`'s aggregate component unfolds to the explicit fold's map. -/
private theorem carriedInit_getD (key : Nat × Int) :
    (carriedInit.2.2.1).getD key zero = zero := by
  simp [carriedInit]

private theorem carriedInit_snd : carriedInit.2.2.2 = 0 := rfl

private theorem carriedInit_fst : carriedInit.1 = none := rfl

/-- The carried weight always equals `members` of the current forum. -/
private theorem carriedStep_weight (members : Nat → Nat)
    (p : Option Nat) (w : Nat) (st : Std.HashMap (Nat × Int) Totals) (n : Nat)
    (hok : ∀ g, p = some g → w = members g)
    (f : Nat) (y : Int) (v : Option Int) :
    (carriedStep members (p, w, st, n) (f, y, v)).2.1 = members f := by
  have h1 : (carriedStep members (p, w, st, n) (f, y, v)).2.1 =
      (if p == some f then w else members f) := rfl
  rw [h1]
  by_cases hsame : p == some f
  · rw [if_pos hsame]
    have hp : p = some f := beq_iff_eq.mp hsame
    exact hok f hp
  · rw [if_neg hsame]

/-- Per-step map invariant: the carried map accumulates `weighted (members f) v`
    at key `(f,y)` on top of the previous map. -/
private theorem carriedStep_getD (members : Nat → Nat)
    (p : Option Nat) (w : Nat) (st : Std.HashMap (Nat × Int) Totals) (n : Nat)
    (hok : ∀ g, p = some g → w = members g)
    (f : Nat) (y : Int) (v : Option Int) (k : Nat × Int) :
    ((carriedStep members (p, w, st, n) (f, y, v)).2.2.1).getD k zero
      = plus (st.getD k zero)
          (if (f, y) == k then weighted (members f) v else zero) := by
  have hU : (carriedStep members (p, w, st, n) (f, y, v)).2.2.1 =
      if (if p == some f then w else members f) == 0 then st else
        st.insert (f, y) (plus (st.getD (f, y) zero)
          (weighted (if p == some f then w else members f) v)) := rfl
  rw [hU]
  have hW : (if p == some f then w else members f) = members f := by
    by_cases hsame : p == some f
    · rw [if_pos hsame]
      have hp : p = some f := beq_iff_eq.mp hsame
      exact hok f hp
    · rw [if_neg hsame]
  rw [hW]
  by_cases h0 : members f == 0
  · rw [if_pos h0]
    have hmem : members f = 0 := beq_iff_eq.mp h0
    have hcontrib : (if (f, y) == k then weighted (members f) v else zero) = zero := by
      by_cases hk : (f, y) == k
      · rw [if_pos hk, hmem, weighted_zero]
      · rw [if_neg hk]
    rw [hcontrib, plus_zero]
  · rw [if_neg h0, Std.HashMap.getD_insert]
    by_cases hk : (f, y) == k
    · rw [if_pos hk, if_pos hk]
      have hky : (f, y) = k := beq_iff_eq.mp hk
      rw [hky]
    · rw [if_neg hk, if_neg hk, plus_zero]

/-- `summarize` of `n` copies of `v` equals `weighted n v`. -/
private theorem summarize_replicate (v : Option Int) (n : Nat) :
    summarize (List.replicate n v) = weighted n v := by
  rw [summarize_eq, List.length_replicate, nnCount_replicate, nnSum_replicate]
  cases v <;> simp [weighted]

/-- The per-row contribution to the reference aggregate. -/
private theorem summarize_contrib (members : Nat → Nat) (key : Nat × Int)
    (f : Nat) (y : Int) (v : Option Int) :
    summarize (if (f, y) == key then List.replicate (members f) v else [])
      = if (f, y) == key then weighted (members f) v else zero := by
  by_cases hk : (f, y) == key
  · rw [if_pos hk, if_pos hk, summarize_replicate]
  · rw [if_neg hk, if_neg hk]
    rfl

/-- Fold invariant for the carried aggregate. -/
private theorem carried_fold_groups (members : Nat → Nat) (rows : List Message) :
    ∀ (s : Option Nat × Nat × Std.HashMap (Nat × Int) Totals × Nat)
      (hok : ∀ g, s.1 = some g → s.2.1 = members g) (k : Nat × Int),
      ((rows.foldl (carriedStep members) s).2.2.1).getD k zero
        = plus (s.2.2.1.getD k zero)
            (summarize (rows.flatMap fun (f, y, v) =>
              if (f, y) == k then List.replicate (members f) v else [])) := by
  induction rows with
  | nil =>
      intro s hok k
      show s.2.2.1.getD k zero = plus (s.2.2.1.getD k zero) zero
      exact (plus_zero _).symm
  | cons r rows ih =>
      intro s hok k
      obtain ⟨f, y, v⟩ := r
      obtain ⟨p, w, st, n⟩ := s
      rw [List.foldl_cons]
      have hok' : ∀ g, (carriedStep members (p, w, st, n) (f, y, v)).1 = some g →
          (carriedStep members (p, w, st, n) (f, y, v)).2.1 = members g := by
        intro g hg
        have h1 : (carriedStep members (p, w, st, n) (f, y, v)).1 = some f := rfl
        rw [h1] at hg
        have hfg : f = g := by simpa using hg
        rw [← hfg]
        exact carriedStep_weight members p w st n hok f y v
      have hih := ih (carriedStep members (p, w, st, n) (f, y, v)) hok' k
      rw [hih]
      rw [carriedStep_getD members p w st n hok f y v k]
      rw [List.flatMap_cons, summarize_append]
      dsimp only
      rw [summarize_contrib]
      exact plus_assoc _ _ _

/-- `countStarts`: number of run starts when scanning `rows` after forum `pf`. -/
private def countStarts (pf : Option Nat) (rows : List Message) : Nat :=
  (rows.foldl (fun (c, pf') (f, y, v) =>
      (c + (if pf' == some f then 0 else 1), some f)) (0, pf)).1

private theorem countStarts_fst_add (pf : Option Nat) (c : Nat) (rows : List Message) :
    (rows.foldl (fun (c', pf') (f, y, v) =>
        (c' + (if pf' == some f then 0 else 1), some f)) (c, pf)).1
    = c + countStarts pf rows := by
  induction rows generalizing c pf with
  | nil => rfl
  | cons r rows ih =>
      obtain ⟨f, y, v⟩ := r
      rw [List.foldl_cons]
      dsimp only
      unfold countStarts
      rw [List.foldl_cons]
      dsimp only
      rw [Nat.zero_add, ih, ih]
      omega

private theorem countStarts_cons (pf : Option Nat) (r : Message) (rows : List Message) :
    countStarts pf (r :: rows) =
      (if pf == some r.1 then 0 else 1) + countStarts (some r.1) rows := by
  obtain ⟨f, y, v⟩ := r
  show (((f, y, v) :: rows).foldl
      (fun (c, pf') (f', y', v') =>
        (c + (if pf' == some f' then 0 else 1), some f')) (0, pf)).1 =
    (if pf == some (f, y, v).1 then 0 else 1) + countStarts (some (f, y, v).1) rows
  rw [List.foldl_cons]
  dsimp only
  rw [Nat.zero_add, countStarts_fst_add]

/-- The head element's run-start increment equals the `pf`-based increment. -/
private theorem countStarts_head_inc (pre : List Message) (f : Nat) (y : Int)
    (v : Option Int) (l' : List Message) :
    (if (pre.length == 0 ||
        (((pre ++ ((f, y, v) :: l'))[pre.length - 1]?.map Prod.fst) != some f))
        then 1 else 0)
      = (if (pre.getLast?.map Prod.fst) == some f then 0 else 1) := by
  cases pre with
  | nil => simp
  | cons p ps =>
      have hlt : (p :: ps).length - 1 < (p :: ps).length := by
        simp only [List.length_cons]; omega
      have hget : ((p :: ps) ++ ((f, y, v) :: l'))[(p :: ps).length - 1]? =
          (p :: ps).getLast? := by
        rw [List.getElem?_append_left hlt, List.getLast?_eq_getElem?]
      rw [hget]
      have hb : ((p :: ps).length == 0) = false := by simp
      rw [hb, bne_eq]
      cases h2 : ((p :: ps).getLast?.map Prod.fst) == some f <;> simp

/-- `countStarts` equals the `zipIdx` run-start predicate over a prefix. -/
private theorem countStarts_zipIdx (pre : List Message) (l : List Message) :
    ((l.zipIdx pre.length).countP fun (r, i) =>
        i == 0 || ((pre ++ l)[i - 1]?.map Prod.fst) != some r.1)
      = countStarts (pre.getLast?.map Prod.fst) l := by
  induction l generalizing pre with
  | nil => rfl
  | cons x l' ih =>
      obtain ⟨f, y, v⟩ := x
      have hlast : (pre ++ [(f, y, v)]).getLast? = some (f, y, v) :=
        List.getLast?_concat
      have hlen : (pre ++ [(f, y, v)]).length = pre.length + 1 := by simp
      have happ : (pre ++ [(f, y, v)]) ++ l' = pre ++ ((f, y, v) :: l') := by
        simp
      have hmap : (some (f, y, v)).map Prod.fst = some f := rfl
      rw [List.zipIdx_cons, List.countP_cons, countStarts_cons]
      have ih' := ih (pre ++ [(f, y, v)])
      rw [hlen, hlast, hmap, happ] at ih'
      rw [ih']
      dsimp only
      rw [countStarts_head_inc pre f y v l']
      omega

/-- Top-level bridge: `countStarts none` is the goal's `zipIdx` count. -/
private theorem countStarts_zipIdx_top (rows : List Message) :
    countStarts none rows =
      (rows.zipIdx.countP fun (r, i) =>
        i == 0 || (rows[i - 1]?.map Prod.fst) != some r.1) := by
  have h := countStarts_zipIdx [] rows
  exact h.symm

/-- Probe increment per row. -/
private theorem carriedProbeInc (p : Option Nat) (f : Nat) :
    (!(p == some f)).toNat = (if p == some f then 0 else 1) := by
  cases h : p == some f <;> rfl

/-- Fold invariant for the probe count. -/
private theorem carried_fold_probes (members : Nat → Nat) (rows : List Message) :
    ∀ (s : Option Nat × Nat × Std.HashMap (Nat × Int) Totals × Nat),
      (rows.foldl (carriedStep members) s).2.2.2 =
        s.2.2.2 + countStarts s.1 rows := by
  induction rows with
  | nil =>
      intro s
      show s.2.2.2 = s.2.2.2 + countStarts s.1 []
      rw [show countStarts s.1 [] = 0 from rfl, Nat.add_zero]
  | cons r rows ih =>
      intro s
      obtain ⟨p, w, st, n⟩ := s
      obtain ⟨f, y, v⟩ := r
      have hstep : carriedStep members (p, w, st, n) (f, y, v) =
          (some f,
           (if p == some f then w else members f),
           (if (if p == some f then w else members f) == 0 then st else
             st.insert (f, y) (plus (st.getD (f, y) zero)
               (weighted (if p == some f then w else members f) v))),
           n + (!(p == some f)).toNat) := rfl
      rw [List.foldl_cons, hstep, ih]
      dsimp only
      rw [countStarts_cons]
      dsimp only
      rw [carriedProbeInc]
      omega

theorem sound_ForumRuns : ForumRuns.Goal := by
  intro members rows key
  show ((rows.foldl (carriedStep members) carriedInit).2.2.1).getD key zero =
      summarize (rows.flatMap fun (f, y, v) =>
        if (f, y) == key then List.replicate (members f) v else [])
    ∧ (rows.foldl (carriedStep members) carriedInit).2.2.2 =
      (rows.zipIdx.countP fun (r, i) =>
        i == 0 || (rows[i - 1]?.map Prod.fst) != some r.1)
  constructor
  · have hfold := carried_fold_groups members rows carriedInit
      (fun g h => by simp [carriedInit] at h) key
    rw [hfold, carriedInit_getD key, zero_plus]
  · have hfold := carried_fold_probes members rows carriedInit
    rw [hfold, carriedInit_snd, carriedInit_fst, Nat.zero_add]
    exact countStarts_zipIdx_top rows


/-! ### L1 `ActiveFriends` and L3 `ForwardReplies`

The two remaining goals are proved in the nested namespace `HistogramAndReplyInvariants`, which hosts a
self-contained development (histogram/index fold invariants for `pull`, and the
`arrive`/`Inv` state invariant for `ForwardReplies`). The public entry points
`sound_ActiveFriends` and `sound_ForwardReplies` below delegate to it. The `HistogramAndReplyInvariants`
development also contains alternate proofs of L2/L4/L5; the primary
`sound_ForumRuns`, `sound_LateForumWeight`, and `sound_DirectoryDegree` above are
the direct proofs developed for this file. -/
namespace HistogramAndReplyInvariants
open TinylambOpt.ResearchGoals.AnalyticsWorkloads
open TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights
open TinylambOpt.ResearchGoals.RecursiveDelta (index)



private theorem foldl_summarize (acc : Totals) (xs : List (Option Int)) :
    xs.foldl (fun a v => plus a (weighted 1 v)) acc = plus acc (summarize xs) := by
  induction xs generalizing acc with
  | nil =>
      rcases acc with ⟨ac, an, as⟩
      simp [summarize, plus, zero]
  | cons x xs ih =>
      rw [List.foldl_cons, ih]
      change plus (plus acc (weighted 1 x)) (summarize xs) =
        plus acc (List.foldl (fun a v => plus a (weighted 1 v)) (plus zero (weighted 1 x)) xs)
      rw [plus_zero_left, ih, plus_assoc]

private theorem summarize_append (xs ys : List (Option Int)) :
    summarize (xs ++ ys) = plus (summarize xs) (summarize ys) := by
  change (xs ++ ys).foldl (fun a v => plus a (weighted 1 v)) zero = _
  rw [List.foldl_append, foldl_summarize]
  rfl

private theorem summarize_replicate (n : Nat) (v : Option Int) :
    summarize (List.replicate n v) = weighted n v := by
  induction n with
  | zero => simp [summarize, weighted, zero]
  | succ n ih =>
      rw [List.replicate_succ]
      change summarize (v :: List.replicate n v) = weighted (n + 1) v
      rw [summarize, List.foldl_cons, plus_zero_left, foldl_summarize, ih]
      cases v with
      | none =>
          simp [weighted, plus]
          omega
      | some z =>
          simp [weighted, plus]
          rw [Int.add_mul, Int.one_mul, Int.add_comm]
          constructor <;> omega

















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








private theorem refRuns_cons (members : Nat → Nat) (f : Nat) (y : Int) (v : Option Int)
    (rows : List Message) (key : Nat × Int) :
    refRuns members ((f, y, v) :: rows) key =
      plus (if (f, y) == key then weighted (members f) v else zero)
        (refRuns members rows key) := by
  unfold refRuns
  rw [List.flatMap_cons]
  by_cases h : (f, y) == key
  · simp [h, summarize_append, summarize_replicate]
  · simp [h]
    rw [plus_zero_left]

private theorem step_getD (key : Nat × Int) (st : Std.HashMap (Nat × Int) Totals)
    (f : Nat) (y : Int) (v : Option Int) (weight : Nat) :
  (let updated := if weight == 0 then st else
      st.insert (f, y) (plus (st.getD (f, y) zero) (weighted weight v))
   updated.getD key zero) =
    plus (st.getD key zero) (if (f, y) == key then weighted weight v else zero) := by
  by_cases hw0 : weight == 0
  · have hw0' : weight = 0 := by simpa using hw0
    subst weight
    simp [hw0, weighted_zero, plus_zero_right]
  · by_cases hkey : (f, y) == key
    · have heq : (f, y) = key := by simpa using hkey
      subst key
      simp [hw0, hkey, Std.HashMap.getD_insert]
    · simp [hw0, hkey, Std.HashMap.getD_insert, plus_zero_right]

private theorem carried_groups_aux (members : Nat → Nat) (rows : List Message)
    (key : Nat × Int) (st : Std.HashMap (Nat × Int) Totals) (prev : Option Nat) (w n : Nat)
    (hw : w = wOf members prev) :
  ((rows.foldl (carryStep members) (prev, w, st, n)).2.2.1).getD key zero =
    plus (st.getD key zero) (refRuns members rows key) := by
  induction rows generalizing st prev w n with
  | nil => simp [refRuns_nil, plus_zero_right]
  | cons row rows ih =>
      rcases row with ⟨f, y, v⟩
      simp only [carryStep, List.foldl_cons]
      let same := prev == some f
      let weight := if same then w else members f
      let updated := if weight == 0 then st else
        st.insert (f, y) (plus (st.getD (f, y) zero) (weighted weight v))
      have hweight : weight = members f := by
        by_cases hs : same
        · have hp : prev = some f := by simpa [same] using hs
          simp [weight, hs, hw, wOf, hp]
        · simp [weight, hs]
      have hw' : weight = wOf members (some f) := by simp [wOf, hweight]
      rw [ih (st := updated) (prev := some f) (w := weight) (n := n + (!same).toNat) hw']
      have hstep := step_getD key st f y v weight
      rw [hstep]
      rw [refRuns_cons]
      rw [hweight]
      by_cases hkey : (f, y) == key
      · simp [hkey, plus_assoc]
      · simp [hkey, plus_assoc, plus_zero_left]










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



private theorem lateForumWeight_aux (fs : List Nat) (ms : List ForumMessage) (k : Nat) :
    summarize (fs.flatMap fun f => if f != k then [] else block ms f) =
      let a := summarize (block ms k)
      (⟨a.cnt * fs.count k, a.nn * fs.count k, a.sum * fs.count k⟩ : Totals) := by
  induction fs with
  | nil => simp [summarize, zero]
  | cons f fs ih =>
      by_cases hf : f == k
      · have hfeq : f = k := by simpa using hf
        subst f
        have hne : (k != k) = false := by simp
        simp only [List.flatMap_cons, List.count_cons, if_pos rfl, hne, Bool.false_eq_true,
          ↓reduceIte]
        rw [summarize_append, ih]
        simp only [hf, ↓reduceIte]
        rcases summarize (block ms k) with ⟨ac, an, as⟩
        change (⟨ac + ac * List.count k fs, an + an * List.count k fs,
          as + as * (List.count k fs : Int)⟩ : Totals) =
          ⟨ac * (List.count k fs + 1), an * (List.count k fs + 1),
            as * ((List.count k fs + 1 : Nat) : Int)⟩
        have hcast : ((List.count k fs + 1 : Nat) : Int) = (List.count k fs : Int) + 1 := by simp
        rw [hcast, Int.mul_add, Int.mul_one]
        simp [Nat.mul_add, Nat.mul_one, Int.add_comm] <;> omega
      · have hne : (f != k) = true := by simpa using hf
        rw [List.flatMap_cons, List.count_cons, if_neg hf, Nat.add_zero, if_pos hne,
          List.nil_append]
        exact ih

theorem LateForumWeight_sound :
    TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights.LateForumWeight.Goal := by
  intro fs ms k
  unfold afterGrouping
  change (let a := summarize (block ms k)
      (⟨a.cnt * fs.count k, a.nn * fs.count k, a.sum * fs.count k⟩ : Totals)) = _
  rw [← lateForumWeight_aux]
  rfl

-- L5 -----------------------------------------------------------------------







private theorem pref_succ (es : List Edge) (i : Nat) :
    pref es (i + 1) = pref es i + (es.filter fun e => e.1 == i).length := by
  unfold pref
  rw [List.range_succ]
  rw [List.foldl_append]
  simp only [List.foldl_cons, List.foldl_nil]
  rw [show (deg es).getD i 0 = (es.filter fun e => e.1 == i).length by
    simp [deg, histogram_getD_nat, count_map_fst]]


private theorem offsets_diff (es : List Edge) (width id : Nat)
    (hall : ∀ e ∈ es, e.1 < width) :
    (offsets es width)[id + 1]?.getD 0 - (offsets es width)[id]?.getD 0 =
      (es.filter fun e => e.1 == id).length := by
  by_cases hid : id < width
  · rw [offsets_get es width (id + 1) (by omega), offsets_get es width id (by omega),
      pref_succ]
    rw [← List.countP_eq_length_filter]
    omega
  · have hfilt : es.filter (fun e => e.1 == id) = [] := by
      induction es with
      | nil => rfl
      | cons e es ih =>
          have he : (e.1 == id) = false := by
            by_cases h : e.1 == id
            · have hw := hall e (by simp)
              have heq : e.fst = id := by simpa using h
              omega
            · simpa using h
          simp [he, ih (by intro z hz; exact hall z (by simp [hz]))]
    rw [hfilt]
    simp
    have hnext : (offsets es width)[id + 1]? = none := by
      rw [offsets_list_get]
      apply List.getElem?_eq_none_iff.mpr
      simp
      omega
    rw [hnext]
    simp


private theorem degreeAvg_fold (dir : Array Nat) (label : String) (acc : Totals) :
    ∀ ps : List Resident,
    ps.foldl (fun st (i, c, age) => if c != label then st else
      plus st (weighted (dir[i + 1]?.getD 0 - dir[i]?.getD 0) age)) acc =
      plus acc (summarize (ps.flatMap fun (id, c, age) =>
        if c == label then List.replicate (dir[id + 1]?.getD 0 - dir[id]?.getD 0) age else [])) := by
  intro ps
  induction ps generalizing acc with
  | nil => simp [summarize, plus_zero_right]
  | cons p ps ih =>
      rcases p with ⟨id, c, age⟩
      simp only [List.foldl_cons, List.flatMap_cons]
      by_cases hcl : c == label
      · have hcl' : c = label := by simpa using hcl
        rw [show (if c != label then acc else
              plus acc (weighted (dir[id + 1]?.getD 0 - dir[id]?.getD 0) age)) =
              plus acc (weighted (dir[id + 1]?.getD 0 - dir[id]?.getD 0) age) by simp [hcl']]
        rw [ih (acc := plus acc (weighted (dir[id + 1]?.getD 0 - dir[id]?.getD 0) age))]
        simp [hcl, summarize_append, summarize_replicate, plus_assoc]
      · have hcl' : c ≠ label := by intro heq; exact hcl (by simp [heq])
        rw [show (if c != label then acc else
              plus acc (weighted (dir[id + 1]?.getD 0 - dir[id]?.getD 0) age)) = acc by simp [hcl']]
        rw [ih (acc := acc)]
        simp [hcl, plus_assoc, plus_zero_left]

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













private theorem summarize_cnt (vs : List (Option Int)) : (summarize vs).cnt = vs.length := by
  induction vs with
  | nil => simp [summarize, zero]
  | cons v vs ih =>
      rw [show summarize (v :: vs) = plus (weighted 1 v) (summarize vs) by
        change (v :: vs).foldl (fun a v => plus a (weighted 1 v)) zero = _
        rw [List.foldl_cons, plus_zero_left, foldl_summarize]]
      simp [plus, weighted, ih]
      omega

private theorem summarize_nil_of_pos_zero {vs : List (Option Int)}
    (hpos : ∀ v ∈ vs, pos v = true) (hzero : summarize vs = zero) : vs = [] := by
  have hc : (summarize vs).cnt = 0 := by rw [hzero]; rfl
  rw [summarize_cnt] at hc
  cases vs with
  | nil => rfl
  | cons v vs => simp at hc















private theorem pendP_append_fresh (pre : List Reply) (r : Reply) (id : Nat)
    (hrnot : r.id ∉ pre.map Reply.id) (hid : id ∉ pre.map Reply.id) (hidr : id ≠ r.id) :
    pendP (pre ++ [r]) id =
      plus (pendP pre id)
        (if r.parent == some id && pos r.score then weighted 1 r.score else zero) := by
  have hmem : id ∉ (pre ++ [r]).map Reply.id := by
    simpa [List.map_append, hid, hidr]
  have hanyPre : pre.any (fun a => a.id == id) = false := any_id_false_of_not_mem hid
  have hanyApp : (pre ++ [r]).any (fun a => a.id == id) = false := any_id_false_of_not_mem hmem
  change (if (pre ++ [r]).any (fun a => a.id == id) then zero else summarize (pendList (pre ++ [r]) id)) =
    plus (if pre.any (fun a => a.id == id) then zero else summarize (pendList pre id))
      (if r.parent == some id && pos r.score then weighted 1 r.score else zero)
  rw [hanyPre, hanyApp, pendList_append, summarize_append]
  cases h : r.parent == some id && pos r.score <;>
    simp [h, summarize_singleton, summarize_nil, plus_zero_left]






private theorem arrive_inv_pending (pre : List Reply) (s : State) (r : Reply)
    (hrnot : r.id ∉ pre.map Reply.id)
    (hYears : ∀ id, s.years[id]? = (pre.find? fun a => a.id == id).map Reply.year)
    (hPend : ∀ id, s.pending.getD id zero = pendP pre id) :
    ∀ id, (arrive s r).pending.getD id zero = pendP (pre ++ [r]) id := by
  intro id
  by_cases hrid : r.id == id
  · have heq : r.id = id := by simpa using hrid
    subst id
    rw [pendP_append_self pre r hrnot]
    rcases hp : r.parent with _ | p
    · rw [arrive_pending_of_none s r hp]
      simp
    · by_cases hps : pos r.score = true
      · rcases hy : (s.years.insert r.id r.year)[p]? with _ | y
        · rw [arrive_pending_unknown s r p hp hps hy]
          have hpn : p ≠ r.id := by
            intro hpr
            subst p
            simp at hy
          have hpnB : (p == r.id) = false := by simpa using hpn
          simp [hpnB, beq_false_symm hpnB, Std.HashMap.getD_insert]
        · rw [arrive_pending_known s r p y hp hps hy]
          simp
      · have hpsf : pos r.score = false := by cases hb : pos r.score <;> simp_all
        rw [arrive_pending_of_notpos s r hpsf]
        simp
  · have hridf : (r.id == id) = false := by cases hb : r.id == id <;> simp_all
    have hErase : (s.pending.erase r.id).getD id zero = s.pending.getD id zero :=
      arrive_getD_erase_ne s.pending hridf
    by_cases hid : id ∈ pre.map Reply.id
    · rw [pendP_append_mem pre r id hid]
      have hany : pre.any (fun a => a.id == id) = true := any_id_eq_iff_mem_map.mpr hid
      have hPid : s.pending.getD id zero = zero := by rw [hPend id]; simp [pendP, hany]
      rcases hp : r.parent with _ | p
      · rw [arrive_pending_of_none s r hp, hErase, hPid]
      · by_cases hps : pos r.score = true
        · rcases hy : (s.years.insert r.id r.year)[p]? with _ | y
          · rw [arrive_pending_unknown s r p hp hps hy]
            have hpn : p ≠ id := by
              intro hpi
              subst p
              have hyS : s.years[id]? = none := by simpa [hridf] using hy
              rcases find_some_of_mem hid with ⟨a, hfa⟩
              have hysome : s.years[id]? = some a.year := by rw [hYears id, hfa]; rfl
              rw [hysome] at hyS
              contradiction
            have hpnB : (p == id) = false := by simpa using hpn
            simp [hpnB, beq_false_symm hpnB, Std.HashMap.getD_insert, hErase, hPid]
          · rw [arrive_pending_known s r p y hp hps hy, hErase, hPid]
        · have hpsf : pos r.score = false := by cases hb : pos r.score <;> simp_all
          rw [arrive_pending_of_notpos s r hpsf, hErase, hPid]
    · have hPid : s.pending.getD id zero = summarize (pendList pre id) := by
        rw [hPend id]
        simp [pendP, any_id_false_of_not_mem hid, pendList]
      have hPendP : pendP pre id = summarize (pendList pre id) := by
        simp [pendP, any_id_false_of_not_mem hid, pendList]
      have hidr : id ≠ r.id := by intro heq; exact hrid (by simp [heq])
      rw [pendP_append_fresh pre r id hrnot hid hidr]
      rcases hp : r.parent with _ | p
      · rw [arrive_pending_of_none s r hp, hErase, hPid, hPendP]
        simp [plus_zero_right]
      · by_cases hps : pos r.score = true
        · rcases hy : (s.years.insert r.id r.year)[p]? with _ | y
          · rw [arrive_pending_unknown s r p hp hps hy]
            by_cases hpid : p == id
            · have hpeq : p = id := by simpa using hpid
              subst p
              simp [hp, hps, hErase, hPid, hPendP]
            · have hpidf : (p == id) = false := by cases hb : p == id <;> simp_all
              simp [hpidf, beq_false_symm hpidf, Std.HashMap.getD_insert,
                hErase, hPid, hPendP, plus_zero_right]
          · rw [arrive_pending_known s r p y hp hps hy, hErase, hPid]
            have hpn : p ≠ id := by
              intro hpi
              subst p
              have hysome : s.years[id]? = some y := by
                rw [years_insert_get_ne s r hridf] at hy
                exact hy
              have hynone : s.years[id]? = none := by
                rw [hYears id, find_none_of_not_mem hid]
                rfl
              rw [hynone] at hysome
              contradiction
            simp [hpn, hPendP, plus_zero_right]
        · have hpsf : pos r.score = false := by cases hb : pos r.score <;> simp_all
          rw [arrive_pending_of_notpos s r hpsf, hErase, hPid, hPendP]
          simp [hpsf, plus_zero_right]




private theorem summarize_flatMap_concat {α : Type} (l : List α) (f g : α → List (Option Int)) :
    summarize (l.flatMap fun a => f a ++ g a) =
      plus (summarize (l.flatMap f)) (summarize (l.flatMap g)) := by
  induction l with
  | nil => simp [summarize_nil, plus_zero_left]
  | cons a l ih =>
      simp only [List.flatMap_cons]
      rw [summarize_append, summarize_append, ih, summarize_append, summarize_append]
      exact plus_swap_middle _ _ _ _





private theorem refP_append_aux (pre : List Reply) (r : Reply) (y : Int) :
    refP (pre ++ [r]) y =
      plus (plus (refP pre y)
        (summarize (pre.flatMap fun a =>
          if a.year == y && rng y then kids r a else [])))
        (if r.year == y && rng y then
          summarize (pendList pre r.id ++ kids r r) else zero) := by
  unfold refP
  rw [List.flatMap_append, summarize_append]
  congr
  · have hflat :
        (pre.flatMap fun a =>
          if a.year == y && rng y then
            ((pre ++ [r]).filter fun b => b.parent == some a.id && pos b.score).map Reply.score
          else []) =
        pre.flatMap (fun a =>
          (if a.year == y && rng y then
            (pre.filter fun b => b.parent == some a.id && pos b.score).map Reply.score
           else []) ++
          (if a.year == y && rng y then kids r a else [])) := by
      apply flatMap_congr
      intro a ha
      exact ref_terms_append pre r a y
    rw [hflat, summarize_flatMap_concat]
  · have hsingleton :
        ([r].filter fun b => b.parent == some r.id && pos b.score).map Reply.score = kids r r := by
      simpa [List.filter_append, List.map_append] using kids_append pre r r
    cases hyq : r.year == y
    · have hneq : r.year ≠ y := by
        intro h
        subst y
        simp at hyq
      cases hrg : rng y
      · simp [summarize_nil, hneq]
      · simp [summarize_nil, hneq]
    · have heq : r.year = y := by simpa using hyq
      cases hrg : rng y
      · simp [summarize_nil, heq]
      · simp [heq, hrg, pendList, hsingleton]

private theorem summarize_flatMap_single_find (pre : List Reply) (c : Reply → Prop) [DecidablePred c]
    (pid : Nat) (v : Option Int) (hnd : (pre.map Reply.id).Nodup) :
    summarize (pre.flatMap fun a => if c a ∧ a.id = pid then [v] else []) =
      match pre.find? (fun a => a.id == pid) with
      | none => zero
      | some a => if c a then weighted 1 v else zero := by
  induction pre with
  | nil => simp [summarize_nil]
  | cons a as ih =>
      simp only [List.map_cons] at hnd
      rw [List.nodup_cons] at hnd
      rcases hnd with ⟨ha_not, has_nd⟩
      by_cases hbe : a.id == pid
      · have haeq : a.id = pid := by simpa using hbe
        have hpidnot : pid ∉ as.map Reply.id := by simpa [haeq] using ha_not
        have hfindAs : (as.find? fun x => x.id == pid) = none := find_none_of_not_mem hpidnot
        have hsumAs : summarize (as.flatMap fun x => if c x ∧ x.id = pid then [v] else []) = zero := by
          rw [ih has_nd, hfindAs]
        rw [List.flatMap_cons]
        by_cases hc : c a
        · simp [haeq, hc]
          change summarize ([v] ++ as.flatMap (fun x => if c x ∧ x.id = pid then [v] else [])) = weighted 1 v
          rw [summarize_append, summarize_singleton, hsumAs, plus_zero_right]
        · simp [haeq, hc, hsumAs]
      · have hane : a.id ≠ pid := by
          intro h
          apply hbe
          simp [h]
        have hfind : (a :: as).find? (fun x => x.id == pid) = as.find? (fun x => x.id == pid) := by
          simp [hbe]
        rw [List.flatMap_cons]
        simp [hane, hfind, ih has_nd]

private theorem kids_sum (pre : List Reply) (r : Reply) (y : Int)
    (hnd : (pre.map Reply.id).Nodup) :
    summarize (pre.flatMap fun a => if a.year == y && rng y then kids r a else []) =
      match r.parent with
      | none => zero
      | some pid =>
          match pre.find? (fun a => a.id == pid) with
          | none => zero
          | some a => if pos r.score && a.year == y && rng y then weighted 1 r.score else zero := by
  rcases hp : r.parent with _ | pid
  · rw [show (pre.flatMap fun a => if a.year == y && rng y then kids r a else []) =
        pre.flatMap (fun _ : Reply => ([] : List (Option Int))) by
      apply flatMap_congr
      intro a ha
      simp [kids, hp]]
    rw [flatMap_nil_eq_nil, summarize_nil]
  · by_cases hpos : pos r.score = true
    · by_cases hrng : rng y = true
      · have hkids : ∀ a : Reply, kids r a = if a.id == pid then [r.score] else [] := by
          intro a
          simp [kids, hp, hpos, beq_comm_nat]
        have hpoint : (pre.flatMap fun a => if a.year == y && rng y then kids r a else []) =
            (pre.flatMap fun a => if a.year = y ∧ a.id = pid then [r.score] else []) := by
          apply flatMap_congr
          intro a ha
          rw [hkids a]
          by_cases hay : a.year == y
          · have hayP : a.year = y := by simpa using hay
            by_cases haid : a.id == pid
            · have haidP : a.id = pid := by simpa using haid
              simp [hayP, haidP, hrng]
            · have haidF : a.id ≠ pid := by
                intro h
                apply haid
                simp [h]
              simp [hayP, haidF]
          · have hayF : a.year ≠ y := by
              intro h
              apply hay
              simp [h]
            simp [hayF]
        rw [hpoint]
        rw [summarize_flatMap_single_find pre (fun a => a.year = y) pid r.score hnd]
        simp [hp, hpos, hrng]
      · rw [show (pre.flatMap fun a => if a.year == y && rng y then kids r a else []) =
            pre.flatMap (fun _ : Reply => ([] : List (Option Int))) by
          apply flatMap_congr
          intro a ha
          simp [kids, hp, hpos, hrng]]
        rw [flatMap_nil_eq_nil, summarize_nil]
        cases hfind : pre.find? (fun a => a.id == pid) <;> simp [hp, hrng, hfind]
    · rw [show (pre.flatMap fun a => if a.year == y && rng y then kids r a else []) =
          pre.flatMap (fun _ : Reply => ([] : List (Option Int))) by
        apply flatMap_congr
        intro a ha
        simp [kids, hp, hpos]]
      rw [flatMap_nil_eq_nil, summarize_nil]
      cases hfind : pre.find? (fun a => a.id == pid) <;> simp [hp, hpos, hfind]


private theorem plus_right_comm (a b c : Totals) : plus (plus a b) c = plus (plus a c) b := by
  rw [plus_assoc, plus_comm b c, ← plus_assoc]










private theorem arrive_inv_groups (pre : List Reply) (s : State) (r : Reply) (y : Int)
    (hnd : (pre.map Reply.id).Nodup) (hrnot : r.id ∉ pre.map Reply.id)
    (hGroups : ∀ y, s.groups.getD y zero = refP pre y)
    (hYears : ∀ id, s.years[id]? = (pre.find? fun a => a.id == id).map Reply.year)
    (hPend : ∀ id, s.pending.getD id zero = pendP pre id) :
    (arrive s r).groups.getD y zero = refP (pre ++ [r]) y := by
  rw [refP_append_aux, kids_sum pre r y hnd, ← hGroups y]
  rcases hp : r.parent with _ | p
  · -- parent is null: only the waiting credit applies
    simp [hp, kids, plus_zero_right]
    rcases hw : s.pending[r.id]? with _ | w
    · have hwait0 := wait_sum_none pre s r hrnot hPend hw
      rw [arrive_groups_none_none s r y hw hp]
      by_cases hry : r.year = y
      · subst y
        by_cases hrng : rng r.year = true
        · simp [hrng, hwait0, range_eq_rng, plus_zero_right]
        · simp [hrng, hwait0, range_eq_rng, plus_zero_right]
      · simp [hry, hwait0, range_eq_rng, plus_zero_right]
    · have hwv := wait_sum_some pre s r w hrnot hPend hw
      rw [arrive_groups_wait_none s r y w hw hp, hwv]
      by_cases hry : r.year = y
      · subst y
        by_cases hrng : rng r.year = true
        · simp [hrng, range_eq_rng, plus_assoc]
        · simp [hrng, range_eq_rng, plus_zero_right]
      · simp [hry, range_eq_rng, plus_zero_right]
  · by_cases hpos : pos r.score = true
    · have hps' : r.score.any (fun v => 0 < v) = true := by simpa [pos] using hpos
      rcases hy : (s.years.insert r.id r.year)[p]? with _ | z
      · -- parent year unknown: the child is buffered, no group credit
        have hpidf : (r.id == p) = false := by
          cases hb : r.id == p
          · rfl
          · have heq : r.id = p := by simpa using hb
            subst p
            simp [Std.HashMap.getElem?_insert] at hy
        have hpne : p ≠ r.id := by
          intro h
          have hb : (r.id == p) = true := by simp [h]
          rw [hpidf] at hb
          contradiction
        have hsp : s.years[p]? = none := by
          rw [years_insert_get_ne s r hpidf] at hy
          exact hy
        have hfindp : (pre.find? fun a => a.id == p) = none := by
          have ht : (pre.find? fun a => a.id == p).map Reply.year = none := by
            rw [← hYears p]
            exact hsp
          cases hf : pre.find? (fun a => a.id == p) <;> simp [hf] at ht ⊢
        simp [hp, hpos, hfindp, kids, plus_zero_right, hpne]
        rcases hw : s.pending[r.id]? with _ | w
        · have hwait0 := wait_sum_none pre s r hrnot hPend hw
          rw [show (arrive s r).groups.getD y zero = s.groups.getD y zero by
            simp [arrive, hw, hp, hps', hy, credit_years, credit_groups_getD], hwait0]
          by_cases hry : r.year = y
          · subst y
            by_cases hrng : rng r.year = true
            · simp [hrng, range_eq_rng, plus_zero_right]
            · simp [hrng, range_eq_rng, plus_zero_right]
          · simp [hry, range_eq_rng, plus_zero_right]
        · have hwv := wait_sum_some pre s r w hrnot hPend hw
          rw [show (arrive s r).groups.getD y zero =
              (if r.year == y && (2010 ≤ r.year && r.year ≤ 2014) then
                plus (s.groups.getD y zero) w else s.groups.getD y zero) by
              simp [arrive, hw, hp, hps', hy, credit_years, credit_groups_getD], hwv]
          by_cases hry : r.year = y
          · subst y
            by_cases hrng : rng r.year = true
            · simp [hrng, range_eq_rng, plus_assoc]
            · simp [hrng, range_eq_rng, plus_zero_right]
          · simp [hry, range_eq_rng, plus_zero_right]
      · -- parent year known
        by_cases hpid : p == r.id
        · have hpeq : p = r.id := by simpa using hpid
          subst p
          have hfindp : (pre.find? fun a => a.id == r.id) = none := find_none_of_not_mem hrnot
          have hz : r.year = z := by simpa [Std.HashMap.getElem?_insert] using hy
          subst z
          simp [hp, hpos, hfindp, kids, plus_zero_right, summarize_append, summarize_singleton]
          rcases hw : s.pending[r.id]? with _ | w
          · have hwait0 := wait_sum_none pre s r hrnot hPend hw
            rw [arrive_groups_none_known s r y r.year r.id hw hp hps' hy]
            by_cases hry : r.year = y
            · subst y
              by_cases hrng : rng r.year = true
              · simp [hrng, hwait0, range_eq_rng, plus_zero_right, plus_zero_left]
              · simp [hrng, hwait0, range_eq_rng, plus_zero_right, plus_zero_left]
            · simp [hry, hwait0, range_eq_rng, plus_zero_right]
          · have hwv := wait_sum_some pre s r w hrnot hPend hw
            rw [arrive_groups_wait_known s r y r.year r.id w hw hp hps' hy, hwv]
            by_cases hry : r.year = y
            · subst y
              by_cases hrng : rng r.year = true
              · simp [hrng, range_eq_rng, plus_assoc]
              · simp [hrng, range_eq_rng, plus_zero_right]
            · simp [hry, range_eq_rng, plus_zero_right]
        · have hpidf : (r.id == p) = false := by
            have hpr : (p == r.id) = false := by cases hb : p == r.id <;> simp_all
            rw [beq_comm_nat]
            exact hpr
          have hpne : p ≠ r.id := by
            intro h
            have hb : (r.id == p) = true := by simp [h]
            rw [hpidf] at hb
            contradiction
          have hsp : s.years[p]? = some z := by
            rw [years_insert_get_ne s r hpidf] at hy
            exact hy
          rcases hf : pre.find? (fun a => a.id == p) with _ | a
          · rw [hYears p, hf] at hsp
            simp at hsp
          · have haz : a.year = z := by
              have h1 : s.years[p]? = some a.year := by rw [hYears p, hf]; rfl
              rw [hsp] at h1
              exact (Option.some.inj h1).symm
            simp [hp, hf, hpos, haz, kids, plus_zero_right, hpne]
            rcases hw : s.pending[r.id]? with _ | w
            · have hwait0 := wait_sum_none pre s r hrnot hPend hw
              rw [arrive_groups_none_known s r y z p hw hp hps' hy]
              by_cases hzy : z = y
              · subst y
                by_cases hrng : rng z = true
                · simp [hrng, hwait0, range_eq_rng, plus_zero_right, plus_zero_left]
                · simp [hrng, hwait0, range_eq_rng, plus_zero_right, plus_zero_left]
              · simp [hzy, hwait0, range_eq_rng, plus_zero_right, plus_zero_left]
            · have hwv := wait_sum_some pre s r w hrnot hPend hw
              rw [arrive_groups_wait_known s r y z p w hw hp hps' hy, hwv]
              by_cases hzy : z = y
              · subst y
                by_cases hrng : rng z = true
                · by_cases hry : r.year = z
                  · simp [hrng, hry, range_eq_rng]
                    exact plus_right_comm _ _ _
                  · simp [hrng, hry, range_eq_rng, plus_zero_right]
                · by_cases hry : r.year = z
                  · simp [hrng, hry, range_eq_rng, plus_zero_right]
                  · simp [hrng, hry, range_eq_rng, plus_zero_right]
              · by_cases hry : r.year = y
                · by_cases hrng : rng y = true
                  · simp [hzy, hry, hrng, range_eq_rng, plus_assoc, plus_zero_left]
                  · simp [hzy, hry, hrng, range_eq_rng, plus_zero_right]
                · simp [hzy, hry, range_eq_rng, plus_zero_right]
    · have hpsf : pos r.score = false := by cases hb : pos r.score <;> simp_all
      have hkids0 :
          (match pre.find? (fun a => a.id == p) with
           | none => zero
           | some a => zero) = zero := by
        cases hf : pre.find? (fun a => a.id == p) <;> simp [hf]
      simp [hp, hpsf, kids, plus_zero_right, hkids0]
      rcases hw : s.pending[r.id]? with _ | w
      · have hwait0 := wait_sum_none pre s r hrnot hPend hw
        rw [arrive_groups_notpos_none s r y p hw hp hpsf, hwait0]
        by_cases hry : r.year = y
        · subst y
          by_cases hrng : rng r.year = true
          · simp [hrng, range_eq_rng, plus_zero_right]
          · simp [hrng, range_eq_rng, plus_zero_right]
        · simp [hry, range_eq_rng, plus_zero_right]
      · have hwv := wait_sum_some pre s r w hrnot hPend hw
        rw [arrive_groups_notpos_wait s r y p w hw hp hpsf, hwv]
        by_cases hry : r.year = y
        · subst y
          by_cases hrng : rng r.year = true
          · simp [hrng, range_eq_rng, plus_assoc]
          · simp [hrng, range_eq_rng, plus_zero_right]
        · simp [hry, range_eq_rng, plus_zero_right]

private theorem arrive_inv (pre : List Reply) (s : State) (r : Reply)
    (hnd : (pre.map Reply.id).Nodup) (hrnot : r.id ∉ pre.map Reply.id) (hInv : Inv pre s) :
    Inv (pre ++ [r]) (arrive s r) := by
  rcases hInv with ⟨hY, hP, hG⟩
  constructor
  · exact arrive_inv_years pre s r hrnot hY
  constructor
  · exact arrive_inv_pending pre s r hrnot hY hP
  · intro y
    exact arrive_inv_groups pre s r y hnd hrnot hG hY hP

private theorem inv_foldl_aux (done : List Reply) (todo : List Reply) (s : State)
    (hnd : ((done ++ todo).map Reply.id).Nodup) (hInv : Inv done s) :
    Inv (done ++ todo) (todo.foldl arrive s) := by
  induction todo generalizing done s with
  | nil => simpa using hInv
  | cons a as ih =>
      have hnd'' : (((done.map Reply.id) ++ [a.id]) ++ as.map Reply.id).Nodup := by
        simpa [List.map_append, List.append_assoc] using hnd
      have happ : ((done.map Reply.id) ++ [a.id]).Nodup := (List.nodup_append.mp hnd'').1
      have hparts := List.nodup_append.mp happ
      have hdoneNd : (done.map Reply.id).Nodup := hparts.1
      have haNotDone : a.id ∉ done.map Reply.id := by
        intro hm
        exact hparts.2.2 a.id hm a.id (by simp) rfl
      have hstep : Inv (done ++ [a]) (arrive s a) :=
        arrive_inv done s a hdoneNd haNotDone hInv
      simpa [List.foldl_cons, List.append_assoc] using
        ih (done := done ++ [a]) (s := arrive s a)
          (by simpa [List.map_append, List.append_assoc] using hnd) hstep


theorem ForwardReplies_sound :
    TinylambOpt.ResearchGoals.AnalyticsWorkloads.SocialGraphJoinWeights.ForwardReplies.Goal := by
  intro rs year hnd
  have hi : Inv rs (rs.foldl arrive {}) := by
    simpa using inv_foldl_aux [] rs ({} : State) (by simpa using hnd) inv_empty
  rcases hi with ⟨_, _, hGroups⟩
  rw [hGroups year, refP_eq_replyRef]

end HistogramAndReplyInvariants

theorem sound_ActiveFriends : ActiveFriends.Goal := HistogramAndReplyInvariants.ActiveFriends_sound

theorem sound_ForwardReplies : ForwardReplies.Goal := HistogramAndReplyInvariants.ForwardReplies_sound

end TinylambOpt.ResearchProofs.AnalyticsWorkloads.SocialGraphJoinWeights
