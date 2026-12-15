import Std

/-! MERGE candidate discovery uses the original target and source bags. Keys are
nullable and equality is SQL ON equality. The FK model uses non-null parent keys,
nullable references and physical row identities for in-statement deletes. -/
namespace TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity

abbrev Key := Option Nat
def eqOn (a b : Key) := a.isSome && a == b
def sourceIds (src : List Key) (k : Key) := (src.zipIdx.filter (fun s => eqOn k s.1)).map Prod.snd
def unmatched (target src : List Key) := src.zipIdx.filter (fun s => !(target.any (eqOn s.1)))
inductive Act where | update | delete | skip
  deriving DecidableEq, Repr
def decideMatched (hits : List Nat) (clauses : List (Bool × Act)) : Except Unit Act := do
  if hits.isEmpty then return .skip
  let action := ((clauses.find? Prod.fst).map Prod.snd).getD .skip
  if hits.length > 1 && action != .skip then throw () else return action

/-- Equal source payloads still have separate ordinals for the one-action-per-target check. -/
def DuplicateSourceIdentityConflict.Goal : Prop := ∀ src k, k.isSome → 1 < src.count k →
  decideMatched (sourceIds src k) [(true,.update)] = .error ()

/-- A false earlier clause must not suppress the first later true clause; unreachable trailing clauses cannot affect its action. -/
def FirstMatchingMergeAction.Goal : Prop := ∀ before after a i,
  (∀ c ∈ before, c.1 = false) → decideMatched [i] (before++(true,a)::after) = .ok a

/-- A source row with a match remains matched even if every WHEN MATCHED condition was false. -/
def NoActionCannotBecomeInsert.Goal : Prop := ∀ target src k i, src[i]? = some k → k.isSome → k ∈ target →
  (k,i) ∉ unmatched target src

/-- Every NULL source key is unmatched even in a target containing NULLs; two NULL source rows stay separate. -/
def NullMergeAntiRowsRetainMultiplicity.Goal : Prop := ∀ target src,
  ((unmatched target src).map Prod.fst).count none = src.count none

structure Row where
  id : Nat
  key : Nat
  parent : Key
  deriving DecidableEq, Repr
def valid (rows : List Row) := ∀ r ∈ rows, ∀ p, r.parent = some p → p ∈ rows.map Row.key
def survivors (rows : List Row) (deleted : List Nat) := rows.filter (fun r => !deleted.contains r.id)
def afterRekey (rows : List Row) (id replacement : Nat) :=
  rows.map (fun r => if r.id == id then {r with key := replacement} else r)

/-- Check reverse references against surviving children and remaining parent multiplicities, including self-references. -/
def DeleteSetForeignKeyCriterion.Goal : Prop := ∀ rows gone, valid rows →
  (valid (survivors rows gone) ↔ ∀ r ∈ survivors rows gone, ∀ p, r.parent = some p →
    ((rows.map Row.key).count p > ((rows.filter (fun x => gone.contains x.id)).map Row.key).count p))

/-- Reject a parent rekey precisely when it removes the last provider of a still-referenced key. -/
def RekeyLastReferencedParent.Goal : Prop := ∀ rows r k, valid rows → r ∈ rows → (rows.map Row.id).Nodup → k ≠ r.key →
  (valid (afterRekey rows r.id k) ↔ (rows.map Row.key).count r.key > 1 ∨ ∀ x ∈ rows, x.parent ≠ some r.key)

def acceptInserts (base : List Nat) : List Row → Bool
  | [] => true
  | r::rs => (r.parent.all base.contains) && acceptInserts (r.key::base) rs

/-- Requiring each parent to exist before its child is inserted suffices for final referential integrity, even when both arrive in this statement. -/
def InsertPhaseOwnEarlierParent.Goal : Prop := ∀ base fresh, valid base →
  acceptInserts (base.map Row.key) fresh → valid (base++fresh)

structure Session where
  committed : List Row
  staged : List Row
  failed : Bool
  deriving DecidableEq, Repr
def publish (s : Session) := if s.failed then s.committed else s.staged
def failAfterDelete (s : Session) (ids : List Nat) := {s with staged := survivors s.staged ids, failed := true}

/-- An FK error after a successful delete prevents precommit from exposing the already staged deletion. -/
def FailedMergePhaseCannotPublishPrefix.Goal : Prop := ∀ s gone, publish (failAfterDelete s gone) = s.committed

#guard (sourceIds [some 2,none,some 2] (some 2)) == [0,2]
#guard acceptInserts [1] [⟨2,2,some 1⟩,⟨3,3,some 2⟩]

end TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_DeleteSetForeignKeyCriterion

open TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity


theorem count_partition (rows : List Row) (gone : List Nat) (p : Nat) :
    (rows.map Row.key).count p = ((survivors rows gone).map Row.key).count p +
      ((rows.filter (fun x => gone.contains x.id)).map Row.key).count p := by
  induction rows with
  | nil => simp [survivors]
  | cons r rs ih =>
      by_cases h : gone.contains r.id = true
      · have hdel : (r :: rs).filter (fun x => gone.contains x.id) =
            r :: (rs.filter (fun x => gone.contains x.id)) :=
          List.filter_cons_of_pos (p := fun x : Row => gone.contains x.id) h
        have hm : r.id ∈ gone := by simpa using h
        have hn : ¬ (fun x : Row => !gone.contains x.id) r = true := by
          intro hn
          simp at hn
          exact hn hm
        have hsurv : survivors (r :: rs) gone = survivors rs gone := by
          unfold survivors
          exact List.filter_cons_of_neg (p := fun x : Row => !gone.contains x.id) hn
        rw [hdel, hsurv]
        rw [List.map_cons, List.map_cons, List.count_cons, List.count_cons, ih]
        omega
      · have hdel : (r :: rs).filter (fun x => gone.contains x.id) =
            rs.filter (fun x => gone.contains x.id) :=
          List.filter_cons_of_neg (p := fun x : Row => gone.contains x.id) h
        have hmnot : r.id ∉ gone := by
          intro hr
          apply h
          simpa using hr
        have hp : (fun x : Row => !gone.contains x.id) r = true := by
          simpa using hmnot
        have hsurv : survivors (r :: rs) gone = r :: survivors rs gone := by
          unfold survivors
          exact List.filter_cons_of_pos (p := fun x : Row => !gone.contains x.id) hp
        rw [hdel, hsurv]
        rw [List.map_cons, List.map_cons, List.count_cons, List.count_cons, ih]
        omega

theorem mem_mapKey_iff_count_pos (l : List Row) (p : Nat) :
    p ∈ l.map Row.key ↔ 0 < (l.map Row.key).count p := by
  constructor
  · intro h
    have hn : (l.map Row.key).count p ≠ 0 := by
      intro hz
      exact (List.count_eq_zero.mp hz) h
    omega
  · intro hpos
    by_cases hmem : p ∈ l.map Row.key
    · exact hmem
    · have hz : (l.map Row.key).count p = 0 := List.count_eq_zero.mpr hmem
      omega

theorem sound : DeleteSetForeignKeyCriterion.Goal := by
  intro rows gone hvalid
  constructor
  · intro hv r hr p hp
    have hmem := hv r hr p hp
    have hpos := (mem_mapKey_iff_count_pos (survivors rows gone) p).mp hmem
    have hpart := count_partition rows gone p
    rw [hpart]
    simpa using (Nat.add_lt_add_right hpos
      (List.count p (List.map Row.key (rows.filter (fun x => gone.contains x.id)))))
  · intro hcount r hr p hp
    apply (mem_mapKey_iff_count_pos (survivors rows gone) p).mpr
    have hpart := count_partition rows gone p
    have hc := hcount r hr p hp
    have hlt : List.count p (List.map Row.key (rows.filter (fun x => gone.contains x.id))) <
        List.count p (List.map Row.key (survivors rows gone)) +
          List.count p (List.map Row.key (rows.filter (fun x => gone.contains x.id))) := by
      simpa [hpart] using hc
    exact (Nat.add_lt_add_iff_right
      (k := List.count p (List.map Row.key (rows.filter (fun x => gone.contains x.id))))).mp
      (by simpa using hlt)

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_DeleteSetForeignKeyCriterion

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_DuplicateSourceIdentityConflict

open TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity


theorem beq_comm_key (a b : Key) : (a == b) = (b == a) := by
  apply Bool.eq_iff_iff.mpr
  constructor <;> intro h
  · exact beq_iff_eq.mpr (beq_iff_eq.mp h).symm
  · exact beq_iff_eq.mpr (beq_iff_eq.mp h).symm

theorem eqOn_count (src : List Key) (k : Key) (hk : k.isSome) :
    (src.filter (fun a => eqOn k a)).length = src.count k := by
  rw [← List.countP_eq_length_filter, List.count_eq_countP]
  induction src with
  | nil => rfl
  | cons a src ih =>
      rw [List.countP_cons, List.countP_cons, ih]
      simp [eqOn, hk, beq_comm_key]

theorem zipIdx_filter_length (src : List Key) (k : Key) (n : Nat) :
    ((src.zipIdx n).filter (fun s => eqOn k s.1)).length =
      (src.filter (fun a => eqOn k a)).length := by
  rw [← List.countP_eq_length_filter, ← List.countP_eq_length_filter]
  induction src generalizing n with
  | nil => rfl
  | cons a src ih =>
      simp only [List.zipIdx]
      rw [List.countP_cons, List.countP_cons, ih]

theorem sourceIds_length (src : List Key) (k : Key) (hk : k.isSome) :
    (sourceIds src k).length = src.count k := by
  rw [sourceIds, List.length_map]
  exact (zipIdx_filter_length src k 0).trans (eqOn_count src k hk)

theorem sound : DuplicateSourceIdentityConflict.Goal := by
  intro src k hk hc
  have hlen := sourceIds_length src k hk
  have hgt : 1 < (sourceIds src k).length := by omega
  have hne : sourceIds src k ≠ [] := by
    intro h
    rw [h] at hgt
    simp at hgt
  simp [decideMatched, hne, hgt]
  rfl

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_DuplicateSourceIdentityConflict

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_FailedMergePhaseCannotPublishPrefix

open TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity


theorem sound : FailedMergePhaseCannotPublishPrefix.Goal := by
  intro s gone
  simp [publish, failAfterDelete]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_FailedMergePhaseCannotPublishPrefix

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_FirstMatchingMergeAction

open TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity


theorem sound : FirstMatchingMergeAction.Goal := by
  intro before after a i hbefore
  simp [decideMatched]
  induction before with
  | nil =>
      rfl
  | cons c cs ih =>
      have hc : c.1 = false := hbefore c (by simp)
      simp [hc]
      apply ih
      intro x hx
      exact hbefore x (by simp [hx])

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_FirstMatchingMergeAction

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_InsertPhaseOwnEarlierParent

open TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity


theorem acceptInserts_mono (l1 l2 : List Nat) (hsub : ∀ x, x ∈ l1 → x ∈ l2) :
    ∀ fresh, acceptInserts l1 fresh = true → acceptInserts l2 fresh = true := by
  intro fresh
  induction fresh generalizing l1 l2 with
  | nil => simp [acceptInserts]
  | cons r rs ih =>
      simp [acceptInserts] at ⊢
      intro h htail
      constructor
      · cases hrp : r.parent with
        | none => simp [hrp]
        | some p =>
            simp [hrp] at h ⊢
            exact hsub p h
      · apply ih (r.key :: l1) (r.key :: l2)
        · intro x hx
          simp at hx ⊢
          rcases hx with rfl | hx
          · exact Or.inl rfl
          · exact Or.inr (hsub x hx)
        · exact htail

theorem sound : InsertPhaseOwnEarlierParent.Goal := by
  intro base fresh hbase hacc
  induction fresh generalizing base with
  | nil => simpa using hbase
  | cons r rs ih =>
      simp [acceptInserts] at hacc
      rw [show base ++ r :: rs = (base ++ [r]) ++ rs by simp]
      apply ih (base ++ [r])
      · intro x hx p hp
        have hx' : x ∈ base ∨ x = r := by simpa using hx
        rcases hx' with hxb | hxr
        · have hb := hbase x hxb p hp
          simpa [List.map_append] using (Or.inl hb : p ∈ base.map Row.key ∨ p ∈ [r.key])
        · subst x
          cases hrp : r.parent with
          | none => simp [hrp] at hp
          | some p0 =>
              simp [hrp] at hp
              subst p0
              have hpbase : p ∈ base.map Row.key := by
                simpa [hrp] using hacc.1
              simpa [List.map_append] using (Or.inl hpbase : p ∈ base.map Row.key ∨ p ∈ [r.key])
      · apply acceptInserts_mono (r.key :: base.map Row.key) ((base ++ [r]).map Row.key)
        · intro x hx
          simp [List.map_append] at hx ⊢
          rcases hx with rfl | hx
          · exact Or.inr rfl
          · exact Or.inl hx
        · exact hacc.2

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_InsertPhaseOwnEarlierParent

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_NoActionCannotBecomeInsert

open TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity


theorem sound : NoActionCannotBecomeInsert.Goal := by
  intro target src k i hget hk hkin
  intro hmem
  simp [unmatched] at hmem
  have hfk := hmem.2 k hkin
  simp [eqOn, hk] at hfk

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_NoActionCannotBecomeInsert

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_NullMergeAntiRowsRetainMultiplicity

open TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity


theorem map_fst_zipIdx_filter (src : List Key) (p : Key → Bool) (n : Nat) :
    ((src.zipIdx n).filter (fun s => p s.1)).map Prod.fst = src.filter p := by
  induction src generalizing n with
  | nil => simp
  | cons a src ih =>
      by_cases h : p a = true
      · simp [List.zipIdx, h, ih (n+1)]
      · simp [List.zipIdx, h, ih (n+1)]

theorem count_none_filter_eqOn (target : List Key) (src : List Key) :
    (src.filter (fun a => !target.any (eqOn a))).count none = src.count none := by
  induction src with
  | nil => simp
  | cons a src ih =>
      by_cases ha : a = none
      · subst a
        have hp : (fun x => !target.any (eqOn x)) none = true := by simp [eqOn]
        rw [List.filter_cons_of_pos (p := fun x => !target.any (eqOn x)) hp]
        simpa [List.count_cons] using ih
      · by_cases hp : (fun x => !target.any (eqOn x)) a = true
        · rw [List.filter_cons_of_pos (p := fun x => !target.any (eqOn x)) hp]
          simpa [List.count_cons, ha] using ih
        · rw [List.filter_cons_of_neg (p := fun x => !target.any (eqOn x)) hp]
          simpa [List.count_cons, ha] using ih

theorem sound : NullMergeAntiRowsRetainMultiplicity.Goal := by
  intro target src
  rw [unmatched]
  rw [map_fst_zipIdx_filter src (fun a => !target.any (eqOn a)) 0]
  exact count_none_filter_eqOn target src

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_NullMergeAntiRowsRetainMultiplicity

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_RekeyLastReferencedParent

open TinylambOpt.ResearchGoals.DatabaseCorrectness.MergeIntegrity

theorem unique_id (rows : List Row) (hnod : (rows.map Row.id).Nodup) {x y : Row}
    (hx : x ∈ rows) (hy : y ∈ rows) (hid : x.id = y.id) : x = y := by
  induction rows with
  | nil => simp at hx
  | cons a tl ih =>
      have hp := List.nodup_cons.mp hnod
      simp at hx hy
      rcases hx with rfl | hx
      · rcases hy with rfl | hy
        · rfl
        · have hzin : y.id ∈ tl.map Row.id := List.mem_map.mpr ⟨y, hy, rfl⟩
          rw [← hid] at hzin
          exact (hp.1 hzin).elim
      · rcases hy with rfl | hy
        · have hxin : x.id ∈ tl.map Row.id := List.mem_map.mpr ⟨x, hx, rfl⟩
          rw [hid] at hxin
          exact (hp.1 hxin).elim
        · exact ih hp.2 hx hy

theorem count_gt_one_witness (rows : List Row) (r : Row) (hr : r ∈ rows)
    (hnod : (rows.map Row.id).Nodup) (hgt : (rows.map Row.key).count r.key > 1) :
    ∃ z ∈ rows, z.key = r.key ∧ z.id ≠ r.id := by
  induction rows with
  | nil => simp at hr
  | cons a tl ih =>
      have hp := List.nodup_cons.mp hnod
      simp at hr
      rcases hr with rfl | hrt
      · have hpos : (tl.map Row.key).count r.key > 0 := by
          have hgt2 : (tl.map Row.key).count r.key + 1 > 1 := by
            simpa [List.count_cons] using hgt
          simpa using hgt2
        have hmem : r.key ∈ tl.map Row.key := by
          by_cases hm : r.key ∈ tl.map Row.key
          · exact hm
          · have hz : (tl.map Row.key).count r.key = 0 := List.count_eq_zero.mpr hm
            omega
        rcases List.mem_map.mp hmem with ⟨z, hzmem, hzkey⟩
        refine ⟨z, by simp [hzmem], hzkey, ?_⟩
        intro hid
        have hzin : z.id ∈ tl.map Row.id := List.mem_map.mpr ⟨z, hzmem, rfl⟩
        rw [hid] at hzin
        exact hp.1 hzin
      · by_cases hak : a.key = r.key
        · have hane : a.id ≠ r.id := by
            intro hid
            have hrmem : r ∈ a :: tl := by simp [hrt]
            have haeq : a = r := unique_id (a :: tl) hnod (by simp) hrmem hid
            have hatl : a ∈ tl := by simpa [haeq] using hrt
            have hidin : a.id ∈ tl.map Row.id := List.mem_map.mpr ⟨a, hatl, rfl⟩
            exact (hp.1 hidin).elim
          exact ⟨a, by simp, hak, hane⟩
        · have hgt' : (tl.map Row.key).count r.key > 1 := by
            simpa [List.count_cons, hak] using hgt
          rcases ih hrt hp.2 hgt' with ⟨z, hz, hzk, hzid⟩
          exact ⟨z, by simp [hz], hzk, hzid⟩

theorem two_members_count (rows : List Row) (r z : Row) (p : Nat) (hr : r ∈ rows) (hz : z ∈ rows)
    (hrz : r ≠ z) (hrk : r.key = p) (hzk : z.key = p) : (rows.map Row.key).count p > 1 := by
  induction rows with
  | nil => simp at hr
  | cons a tl ih =>
      simp at hr hz
      rcases hr with rfl | hrt
      · rcases hz with rfl | hzt
        · exact (hrz rfl).elim
        · have hpos : (tl.map Row.key).count p > 0 := by
            by_cases hm : p ∈ tl.map Row.key
            · have hn : (tl.map Row.key).count p ≠ 0 := by
                intro hz0
                exact (List.count_eq_zero.mp hz0) hm
              omega
            · have hzmem : p ∈ tl.map Row.key := List.mem_map.mpr ⟨z, hzt, hzk⟩
              exact (hm hzmem).elim
          simpa [List.map_cons, List.count_cons, hrk] using (Nat.succ_lt_succ hpos)
      · rcases hz with rfl | hzt
        · have hpos : (tl.map Row.key).count p > 0 := by
            by_cases hm : p ∈ tl.map Row.key
            · have hn : (tl.map Row.key).count p ≠ 0 := by
                intro hz0
                exact (List.count_eq_zero.mp hz0) hm
              omega
            · have hzmem : p ∈ tl.map Row.key := List.mem_map.mpr ⟨r, hrt, hrk⟩
              exact (hm hzmem).elim
          simpa [List.map_cons, List.count_cons, hzk] using (Nat.succ_lt_succ hpos)
        · have hgt' : (tl.map Row.key).count p > 1 := ih hrt hzt
          by_cases hap : a.key = p
          · have hn : 0 < List.count p (List.map Row.key tl) := by omega
            simpa [List.map_cons, List.count_cons, hap] using (Nat.succ_lt_succ hn)
          · simpa [List.count_cons, hap] using hgt'

theorem afterRekey_single_key (x : Row) (id k : Nat) :
    (if x.id == id then {x with key := k} else x).key = if x.id = id then k else x.key := by
  by_cases h : x.id = id <;> simp [h, beq_iff_eq]

theorem afterRekey_keys (rows : List Row) (id k : Nat) :
    (afterRekey rows id k).map Row.key = rows.map (fun x => if x.id = id then k else x.key) := by
  induction rows with
  | nil => simp [afterRekey]
  | cons a tl ih =>
      by_cases h : a.id = id
      · simp [afterRekey, h, ih, beq_iff_eq]
        intro x hx
        by_cases hxi : x.id = id <;> simp [hxi]
      · simp [afterRekey, h, ih, beq_iff_eq]
        intro x hx
        by_cases hxi : x.id = id <;> simp [hxi]

theorem afterRekey_mem_iff (rows : List Row) (id k p : Nat) :
    p ∈ (afterRekey rows id k).map Row.key ↔
      ∃ x ∈ rows, (if x.id = id then k else x.key) = p := by
  rw [afterRekey_keys]
  simp [List.mem_map]

theorem rekey_key_mem_iff (rows : List Row) (r : Row) (k : Nat) (hr : r ∈ rows)
    (hnod : (rows.map Row.id).Nodup) (hne : k ≠ r.key) :
    r.key ∈ (afterRekey rows r.id k).map Row.key ↔
      ∃ z ∈ rows, z.key = r.key ∧ z.id ≠ r.id := by
  constructor
  · intro h
    rcases (afterRekey_mem_iff rows r.id k r.key).mp h with ⟨x, hx, hxk⟩
    have hneid : x.id ≠ r.id := by
      intro hid
      have : k = r.key := by simpa [hid] using hxk
      exact hne this
    refine ⟨x, hx, ?_, hneid⟩
    simpa [hneid] using hxk
  · rintro ⟨z, hz, hzk, hzid⟩
    apply (afterRekey_mem_iff rows r.id k r.key).mpr
    exact ⟨z, hz, by simpa [hzid] using hzk⟩

theorem mem_rows_to_after (rows : List Row) (r : Row) (k p : Nat) (hr : r ∈ rows)
    (hnod : (rows.map Row.id).Nodup) (hp : p ≠ r.key) :
    p ∈ rows.map Row.key → p ∈ (afterRekey rows r.id k).map Row.key := by
  intro hpmem
  rcases List.mem_map.mp hpmem with ⟨x, hx, hxkey⟩
  apply (afterRekey_mem_iff rows r.id k p).mpr
  refine ⟨x, hx, ?_⟩
  by_cases hidb : x.id == r.id
  · have hid : x.id = r.id := beq_iff_eq.mp hidb
    have hxr : x = r := unique_id rows hnod hx hr hid
    subst x
    exact (hp hxkey.symm).elim
  · have hneid : x.id ≠ r.id := by
      intro h
      exact hidb (beq_iff_eq.mpr h)
    simpa [hneid] using hxkey

theorem sound : RekeyLastReferencedParent.Goal := by
  intro rows r k hvalid hr hnod hne
  constructor
  · intro hv
    by_cases hgt : (rows.map Row.key).count r.key > 1
    · exact Or.inl hgt
    · right
      intro x hx hpkey
      let y := if x.id == r.id then {x with key := k} else x
      have hy : y ∈ afterRekey rows r.id k := by
        rw [afterRekey]
        exact List.mem_map.mpr ⟨x, hx, rfl⟩
      have hypar : y.parent = some r.key := by
        by_cases hidb : x.id == r.id <;> simp [y, hidb] at hpkey ⊢ <;> exact hpkey
      have hpkey' : r.key ∈ (afterRekey rows r.id k).map Row.key := hv y hy r.key hypar
      have hwit := (rekey_key_mem_iff rows r k hr hnod hne).mp hpkey'
      rcases hwit with ⟨z, hz, hzk, hzid⟩
      have hgt' : (rows.map Row.key).count r.key > 1 := by
        have hzr : z ≠ r := by
          intro heq
          subst z
          exact hzid rfl
        exact two_members_count rows r z r.key hr hz (fun h => hzr h.symm) rfl hzk
      exact (hgt hgt').elim
  · intro hrhs
    intro x hx p hpar
    rcases List.mem_map.mp hx with ⟨y, hy, hyx⟩
    have hpar_y : y.parent = some p := by
      rw [← hyx] at hpar
      by_cases hidb : y.id == r.id <;> simp [hidb] at hpar ⊢ <;> exact hpar
    have hpmem : p ∈ rows.map Row.key := hvalid y hy p hpar_y
    rcases hrhs with hgt | hnone
    · by_cases hp : p = r.key
      · subst p
        apply (rekey_key_mem_iff rows r k hr hnod hne).mpr
        exact count_gt_one_witness rows r hr hnod hgt
      · exact mem_rows_to_after rows r k p hr hnod hp hpmem
    · have hp : p ≠ r.key := by
        intro heq
        subst p
        exact hnone y hy hpar_y
      exact mem_rows_to_after rows r k p hr hnod hp hpmem

end TinylambOpt.ResearchProofs.DatabaseCorrectness.Goal_MergeIntegrity_RekeyLastReferencedParent
