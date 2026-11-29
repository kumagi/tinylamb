import TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs
import TinylambOpt.AggBase
import TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ab28f35420
import TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87
import TinylambOpt.ResearchProofs.November26.Proof_Tpcds_Q29
import TinylambOpt.ResearchProofs.StdHelperCommon

/-!
# SF30ScalingAndJoinCliffs

Machine-checked proofs for the optimization and execution contracts extracted
from the EVO-X2 SF=30 investigation. Each theorem discharges one `Goal` from
`TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs`, so the executor may switch
between the modeled plans (compressed bitsets, pushdowns, pre-aggregations,
surrogate keys, Bloom pruning) without changing the modeled SQL result.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.SF30ScalingAndJoinCliffs

open TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs
open TinylambOpt.ResearchGoals.QueryRewrites (forKey)

theorem stridedDenseBitsetSound :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.StridedDenseBitsetSound.Goal := by
  intro keys base stride x hstride hkeys
  dsimp only
  rw [List.contains_iff_mem, List.contains_iff_mem]
  constructor
  · rintro ⟨hbx, hmod, hslot⟩
    rw [List.mem_map] at hslot
    obtain ⟨k, hk, hkq⟩ := hslot
    have hkprops := hkeys k hk
    have hkdecomp : k - base = stride * ((k - base) / stride) := by
      simpa [hkprops.2] using (Nat.div_add_mod (k - base) stride).symm
    have hxdecomp : x - base = stride * ((x - base) / stride) := by
      simpa [hmod] using (Nat.div_add_mod (x - base) stride).symm
    rw [hkq] at hkdecomp
    have hkx : k = x := by omega
    simpa [hkx] using hk
  · intro hxmem
    have hxprops := hkeys x hxmem
    exact ⟨hxprops.1, hxprops.2, by
      rw [List.mem_map]
      exact ⟨x, hxmem, rfl⟩⟩

theorem twoLevelPagedBitsetSound :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.TwoLevelPagedBitsetSound.Goal := by
  intro keys pageBits x hpage
  dsimp only
  rw [List.contains_iff_mem, List.contains_iff_mem, List.contains_iff_mem]
  constructor
  · rintro ⟨_, hslot⟩
    rw [List.mem_map] at hslot
    obtain ⟨k, hkfilter, hkres⟩ := hslot
    rw [List.mem_filter] at hkfilter
    have hkpage : k / pageBits = x / pageBits := of_decide_eq_true hkfilter.2
    have hkdecomp : k = pageBits * (k / pageBits) + k % pageBits := (Nat.div_add_mod k pageBits).symm
    have hxdecomp : x = pageBits * (x / pageBits) + x % pageBits := (Nat.div_add_mod x pageBits).symm
    rw [hkpage, hkres] at hkdecomp
    have hkx : k = x := by omega
    simpa [hkx] using hkfilter.1
  · intro hxmem
    constructor
    · rw [List.mem_eraseDups, List.mem_map]
      exact ⟨x, hxmem, rfl⟩
    · rw [List.mem_map]
      exact ⟨x, by
        rw [List.mem_filter]
        exact ⟨hxmem, by simp⟩, rfl⟩

theorem selectiveDeferredMaterializeCost :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.SelectiveDeferredMaterializeCost.Goal := by
  intro numBlocks hitBlocks hhit
  have hsub : List.range numBlocks ⊆ hitBlocks.eraseDups := by
    intro b hb
    rw [List.mem_range] at hb
    exact List.mem_eraseDups.mpr (hhit b hb)
  have hle := List.Nodup.length_le_of_subset (l₁ := List.range numBlocks)
    (l₂ := hitBlocks.eraseDups) List.nodup_range hsub
  simpa using hle

theorem semiJoinDomainPushdownBeforeGroupBy :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.SemiJoinDomainPushdownBeforeGroupBy.Goal := by
  intro rows domain k hk
  dsimp only
  have hfil : (rows.filter (fun r => domain.contains r.1)).filter
      (fun r => decide (r.1 = k)) = rows.filter (fun r => decide (r.1 = k)) := by
    rw [List.filter_filter]
    apply List.filter_congr
    intro r _
    by_cases hr : r.1 = k
    · have hc : domain.contains r.1 = true := by simpa [hr] using (List.contains_iff_mem.mpr hk)
      simp [hr, hc, hk]
    · simp [hr]
  rw [hfil]
  simp

theorem exactIntSumFactorization :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.ExactIntSumFactorization.Goal := by
  intro groups
  dsimp only
  have hrep : ∀ (n : Nat) (v : Int), (List.replicate n v).sum = (n : Int) * v := by
    intro n
    induction n with
    | zero => intro v; simp
    | succ n ih =>
        intro v
        simp only [List.replicate_succ, List.sum_cons]
        rw [ih]
        rw [Int.natCast_add, Int.natCast_one, Int.add_mul]
        omega
  induction groups with
  | nil => simp
  | cons g gs ih =>
      simp only [List.map_cons, List.flatMap_cons, List.sum_cons, List.sum_append]
      rw [ih, hrep]

theorem partitionedGroupByMergeUniqueness :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.PartitionedGroupByMergeUniqueness.Goal := by
  intro partitions
  dsimp only
  have hboth : ∀ k : Nat,
      (partitions.map (fun p => (p.filter (fun r => decide (r.1 = k))).length)).sum =
          ((partitions.flatten.filter (fun r => decide (r.1 = k))).length) ∧
      (partitions.map (fun p => ((p.filter (fun r => decide (r.1 = k))).map Prod.snd).sum)).sum =
          ((partitions.flatten.filter (fun r => decide (r.1 = k))).map Prod.snd).sum := by
    intro k
    induction partitions with
    | nil => simp
    | cons p ps ih =>
        constructor
        · simp only [List.flatten_cons, List.map_cons, List.sum_cons, List.filter_append,
            List.length_append, ih.1]
        · simp only [List.flatten_cons, List.map_cons, List.sum_cons, List.filter_append,
            List.map_append, List.sum_append, ih.2]
  constructor
  · exact TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d.V1.bip_nodup_eraseDups _
  · intro k _
    exact hboth k

theorem disjunctiveExistsToUnionSemiJoin :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.DisjunctiveExistsToUnionSemiJoin.Goal := by
  intro outerKeys innerA innerB
  simp [List.contains_append]

theorem cteSelfJoinToConditionalAggregate :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.CteSelfJoinToConditionalAggregate.Goal := by
  intro rows t1 t2 k hne
  dsimp only
  have hsum : ∀ t : Nat,
      ((rows.filter (fun (rk, _, _) => decide (rk = k))).map
        (fun (_, rt, v) => if rt = t then v else 0)).sum =
      ((rows.filter (fun (rk, rt, _) => decide (rk = k ∧ rt = t))).map
        (fun (_, _, v) => v)).sum := by
    intro t
    induction rows with
    | nil => simp
    | cons r rs ih =>
        by_cases hk : r.1 = k <;> by_cases ht : r.2.1 = t <;> simp [hk, ht, ih]
  intro _
  exact ⟨hsum t1, hsum t2⟩

theorem surrogateKeySetOpReduction :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.SurrogateKeySetOpReduction.Goal := by
  intro left right proj hinj
  constructor
  · intro a
    apply Bool.eq_iff_iff.mpr
    constructor
    · intro h
      have hmem : a ∈ (left.filter (fun k => right.contains k)).map proj :=
        List.contains_iff_mem.mp h
      rcases List.mem_map.mp hmem with ⟨k, hkf, hproj⟩
      have hkparts := List.mem_filter.mp hkf
      rw [Bool.and_eq_true]
      constructor
      · exact List.contains_iff_mem.mpr (List.mem_map.mpr ⟨k, hkparts.1, hproj⟩)
      · exact List.contains_iff_mem.mpr
          (List.mem_map.mpr ⟨k, List.contains_iff_mem.mp hkparts.2, hproj⟩)
    · intro h
      rw [Bool.and_eq_true] at h
      have hp := h
      have hmemL : a ∈ left.map proj := List.contains_iff_mem.mp hp.1
      have hmemR : a ∈ right.map proj := List.contains_iff_mem.mp hp.2
      rcases List.mem_map.mp hmemL with ⟨k₁, hk₁, hp₁⟩
      rcases List.mem_map.mp hmemR with ⟨k₂, hk₂, hp₂⟩
      have hk : k₁ = k₂ :=
        hinj k₁ k₂ (Or.inl hk₁) (Or.inr hk₂) (hp₁.trans hp₂.symm)
      apply List.contains_iff_mem.mpr
      apply List.mem_map.mpr
      refine ⟨k₁, ?_, hp₁⟩
      apply List.mem_filter.mpr
      exact ⟨hk₁, by simpa [hk] using (List.contains_iff_mem.mpr hk₂ : right.contains k₂ = true)⟩
  · intro a
    apply Bool.eq_iff_iff.mpr
    constructor
    · intro h
      have hmem : a ∈ (left.filter (fun k => !right.contains k)).map proj :=
        List.contains_iff_mem.mp h
      rcases List.mem_map.mp hmem with ⟨k, hkf, hproj⟩
      have hkparts := List.mem_filter.mp hkf
      have hknot : right.contains k ≠ true := by
        intro hc
        have hfalse : (!right.contains k) = false := by rw [hc]; rfl
        rw [hfalse] at hkparts
        simp at hkparts
      rw [Bool.and_eq_true]
      constructor
      · exact List.contains_iff_mem.mpr (List.mem_map.mpr ⟨k, hkparts.1, hproj⟩)
      · have hnotR : (right.map proj).contains a ≠ true := by
          intro hR
          rcases List.mem_map.mp (List.contains_iff_mem.mp hR) with ⟨k₂, hk₂, hp₂⟩
          have hk : k = k₂ :=
            hinj k k₂ (Or.inl hkparts.1) (Or.inr hk₂) (hproj.trans hp₂.symm)
          exact hknot (by simpa [hk] using (List.contains_iff_mem.mpr hk₂ : right.contains k₂ = true))
        by_cases hR : (right.map proj).contains a = true
        · exact False.elim (hnotR hR)
        · have hRfalse : (right.map proj).contains a = false := by
            cases hck : (right.map proj).contains a
            · rfl
            · exact False.elim (hR hck)
          rw [hRfalse]
          rfl
    · intro h
      rw [Bool.and_eq_true] at h
      have hp := h
      have hnotR : (right.map proj).contains a ≠ true := by
        intro hc
        rw [hc] at hp
        simp at hp
      rcases List.mem_map.mp (List.contains_iff_mem.mp hp.1) with ⟨k, hkleft, hproj⟩
      apply List.contains_iff_mem.mpr
      apply List.mem_map.mpr
      refine ⟨k, ?_, hproj⟩
      apply List.mem_filter.mpr
      refine ⟨hkleft, ?_⟩
      by_cases hc : right.contains k = true
      · exact False.elim (hnotR (List.contains_iff_mem.mpr
          (List.mem_map.mpr ⟨k, List.contains_iff_mem.mp hc, hproj⟩)))
      · have hcfalse : right.contains k = false := by
          cases hck : right.contains k <;> simp_all
        rw [hcfalse]
        rfl

private theorem joinFilterEq (left : List (Nat × Nat × Int)) (right : List (Nat × Int)) (g : Nat) :
    (left.flatMap (fun (kL, gL, vL) =>
      (right.filter (fun (kR, _) => decide (kL = kR))).map (fun (_, vR) => (gL, vL, vR)))).filter
        (fun (gL, _, _) => decide (gL = g)) =
    (left.filter (fun (_, gL, _) => decide (gL = g))).flatMap (fun (kL, _, vL) =>
      (right.filter (fun (kR, _) => decide (kR = kL))).map (fun (_, vR) => (g, vL, vR))) := by
  induction left with
  | nil => simp
  | cons r rs ih =>
      simp only [List.flatMap_cons, List.filter_append]
      by_cases hg : r.2.1 = g
      · rw [List.filter_cons_of_pos (by simp [hg])]
        rw [List.flatMap_cons]
        rw [ih]
        have hfilt : right.filter (fun (kR, _) => decide (r.1 = kR)) =
            right.filter (fun (kR, _) => decide (kR = r.1)) := by
          apply List.filter_congr
          intro x hx
          by_cases h : r.1 = x.1 <;> simp [h, eq_comm]
        congr 1
        rw [hfilt, hg]
        apply List.filter_eq_self.mpr
        intro t ht
        rcases List.mem_map.mp ht with ⟨x, hx, rfl⟩
        simp
      · rw [List.filter_cons_of_neg (by simp [hg])]
        rw [ih]
        have hempty : ((right.filter (fun (kR, _) => decide (r.1 = kR))).map
            (fun (_, vR) => (r.2.1, r.2.2, vR))).filter
              (fun (gL, _, _) => decide (gL = g)) = [] := by
          apply List.eq_nil_iff_forall_not_mem.mpr
          intro t ht
          rcases List.mem_filter.mp ht with ⟨hm, hp⟩
          rcases List.mem_map.mp hm with ⟨x, hx, rfl⟩
          exact hg (of_decide_eq_true hp)
        rw [hempty]
        simp

private theorem forKeyFilterMapEq (rows : List (Nat × Nat × Int)) (k g : Nat) :
    forKey ((rows.filter (fun (_, gL, _) => decide (gL = g))).map (fun (k, _, v) => (k, v))) k =
    ((rows.filter (fun (kL, gL, _) => decide (kL = k ∧ gL = g))).map (fun (_, _, v) => v)) := by
  induction rows with
  | nil => simp [forKey]
  | cons r rs ih =>
      by_cases hk : r.1 = k <;> by_cases hg : r.2.1 = g <;>
      simp [forKey, List.filter_map, List.filter_filter, Function.comp_def, hk, hg, ih, beq_iff_eq]
      all_goals
        apply congrArg (fun l : List (Nat × Nat × Int) => l.map (fun x => x.2.snd))
        apply List.filter_congr
        intro a ha
        by_cases h : a.1 = k <;> simp [h, beq_iff_eq]

private theorem replicateSumInt (n : Nat) (v : Int) : (List.replicate n v).sum = (n : Int) * v := by
  induction n with
  | zero => simp
  | succ n ih =>
      simp only [List.replicate_succ, List.sum_cons]
      rw [ih]
      rw [Int.natCast_add, Int.natCast_one, Int.add_mul]
      omega

private theorem sumFlatMapInt {α : Type} (l : List α) (f : α → List Int) :
    (l.flatMap f).sum = (l.map (fun a => (f a).sum)).sum := by
  induction l with
  | nil => simp
  | cons a t ih => simp [ih]

private theorem sumMulConstOfFstEq (l : List (Nat × Int)) (k : Nat) (c : Int)
    (h : ∀ r ∈ l, r.1 = k) :
    (l.map (fun r => r.2 * c)).sum = (l.map Prod.snd).sum * c := by
  induction l with
  | nil => simp
  | cons r rs ih =>
      have hr : r.1 = k := h r (by simp)
      have hrs : ∀ r ∈ rs, r.1 = k := fun r hr => h r (by simp [hr])
      simp only [List.map_cons, List.sum_cons]
      rw [ih hrs]
      rw [Int.add_mul]

private theorem countFstFilterEq (l : List (Nat × Int)) (k : Nat) :
    (l.map Prod.fst).count k = (l.filter (fun r => decide (r.1 = k))).length := by
  induction l with
  | nil => simp
  | cons r rs ih =>
      by_cases hr : r.1 = k <;> simp [hr, ih]

theorem bilateralMultiplicityPreAggJoin :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.BilateralMultiplicityPreAggJoin.Goal := by
  intro left right g
  dsimp only
  let good := left.filter (fun (_, gL, _) => decide (gL = g))
  let goodPairs := good.map (fun (k, _, v) => (k, v))
  let keys := (left.map Prod.fst).eraseDups
  let goodKeys := (goodPairs.map Prod.fst).eraseDups
  let rightK (k : Nat) := right.filter (fun (kR, _) => decide (kR = k))
  let rightLen (k : Nat) := (rightK k).length
  let rightSum (k : Nat) := ((rightK k).map Prod.snd).sum
  let leftRows (k : Nat) := left.filter (fun (kL, gL, _) => decide (kL = k ∧ gL = g))
  have hjoin : let joined := left.flatMap (fun (kL, gL, vL) =>
        (right.filter (fun (kR, _) => decide (kL = kR))).map
          (fun (_, vR) => (gL, vL, vR)))
      joined.filter (fun (gL, _, _) => decide (gL = g)) =
      good.flatMap (fun (kL, _, vL) =>
        (rightK kL).map (fun (_, vR) => (g, vL, vR))) := by
    dsimp only
    dsimp [good, rightK]
    exact joinFilterEq left right g
  have hleftRows : ∀ k : Nat,
      leftRows k = good.filter (fun (kL, _, _) => decide (kL = k)) := by
    intro k
    dsimp [leftRows, good]
    rw [List.filter_filter]
    apply List.filter_congr
    intro r _
    by_cases hk : r.1 = k <;> by_cases hg : r.2.1 = g <;> simp [hk, hg]
  have hsubKeys : ∀ k : Nat, k ∈ goodKeys → k ∈ keys := by
    intro k hk
    dsimp [goodKeys] at hk
    have hk' : k ∈ goodPairs.map Prod.fst := List.mem_eraseDups.mp hk
    rcases List.mem_map.mp hk' with ⟨r, hr, hrk⟩
    dsimp [goodPairs] at hr
    rcases List.mem_map.mp hr with ⟨row, hrow, hrowr⟩
    have hrowk : row.1 = k := by
      rw [← hrk]
      exact congrArg Prod.fst hrowr
    dsimp [good, keys]
    apply List.mem_eraseDups.mpr
    exact List.mem_map.mpr ⟨row, (List.mem_filter.mp hrow).1, hrowk⟩
  have hzeroRows : ∀ k : Nat, k ∈ keys → k ∉ goodKeys → (leftRows k).length = 0 := by
    intro k hk hknot
    rw [List.length_eq_zero_iff, List.eq_nil_iff_forall_not_mem]
    intro r hr
    have hr' := List.mem_filter.mp hr
    have hpair : r.1 = k ∧ r.2.1 = g := of_decide_eq_true hr'.2
    have hrg : r ∈ good := by
      dsimp [good]
      exact List.mem_filter.mpr ⟨hr'.1, by simp [hpair.2]⟩
    apply hknot
    dsimp [goodKeys]
    apply List.mem_eraseDups.mpr
    apply List.mem_map.mpr
    refine ⟨(r.1, r.2.2), ?_, hpair.1⟩
    dsimp [goodPairs]
    apply List.mem_map.mpr
    exact ⟨r, hrg, rfl⟩
  let bucket (k : Nat) := goodPairs.filter (fun r : Nat × Int => r.1 == k)
  have hzeroList : ∀ k : Nat, k ∈ keys → k ∉ goodKeys → leftRows k = [] := by
    intro k hk hknot
    rw [← List.length_eq_zero_iff]
    exact hzeroRows k hk hknot
  have hperm : goodPairs.Perm (goodKeys.flatMap bucket) := by
    dsimp [goodKeys]
    apply TinylambOpt.perm_buckets_of_nodup (fun r : Nat × Int => r.1)
    · exact TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d.V1.bip_nodup_eraseDups _
    · intro row hrow
      exact List.mem_eraseDups.mpr (List.mem_map.mpr ⟨row, hrow, rfl⟩)
  have hbucketVals : ∀ k : Nat,
      forKey goodPairs k = ((leftRows k).map (fun (_, _, v) => v)) := by
    intro k
    dsimp [goodPairs, good, leftRows]
    exact forKeyFilterMapEq left k g
  have hbucketV : ∀ k : Nat,
      ((bucket k).map (fun r => r.2 * (rightLen r.1 : Int))).sum =
        ((leftRows k).map (fun (_, _, v) => v)).sum * (rightLen k : Int) := by
    intro k
    have hvals := hbucketVals k
    dsimp [forKey, bucket] at hvals
    rw [← hvals]
    have hmap : (bucket k).map (fun r => r.2 * (rightLen r.1 : Int)) =
        (bucket k).map (fun r => r.2 * (rightLen k : Int)) := by
      apply List.map_congr_left
      intro r hr
      have hmem : r ∈ goodPairs ∧ r.1 == k := by simpa [bucket] using hr
      have hrk : r.1 = k := beq_iff_eq.mp hmem.2
      simp [hrk]
    rw [hmap]
    apply sumMulConstOfFstEq
    intro r hr
    have hmem : r ∈ goodPairs ∧ r.1 == k := by simpa [bucket] using hr
    exact beq_iff_eq.mp hmem.2
  have hbucketR : ∀ k : Nat,
      ((bucket k).map (fun _ => rightSum k)).sum =
        ((leftRows k).length : Int) * rightSum k := by
    intro k
    rw [List.map_const', replicateSumInt]
    have hblen : (bucket k).length = (leftRows k).length := by
      have h1 : (bucket k).length = (forKey goodPairs k).length := by
        dsimp [forKey, bucket]
        simp
      rw [h1, hbucketVals k]
      simp
    rw [hblen]
  have hcountGood : ∀ k : Nat, (goodPairs.map Prod.fst).count k = (leftRows k).length := by
    intro k
    rw [countFstFilterEq]
    have hfiltEq : goodPairs.filter (fun r => decide (r.1 = k)) = bucket k := by
      dsimp [bucket]
      apply List.filter_congr
      intro r hr
      by_cases h : r.1 = k <;> simp [h, beq_iff_eq]
    rw [hfiltEq]
    have hlen := congrArg List.length (hbucketVals k)
    have h1 : (bucket k).length = (forKey goodPairs k).length := by
      dsimp [forKey, bucket]
      simp
    rw [h1, hlen]
    simp
  have hcountJoined : (let joined := left.flatMap (fun (kL, gL, vL) =>
        (right.filter (fun (kR, _) => decide (kL = kR))).map
          (fun (_, vR) => (gL, vL, vR)))
      joined.filter (fun (gL, _, _) => decide (gL = g))).length =
      (goodKeys.map (fun k => (leftRows k).length * rightLen k)).sum := by
    rw [hjoin]
    simp only [List.length_flatMap, List.length_map]
    have hmapEq : good.map (fun a => (rightK a.fst).length) =
        (good.map Prod.fst).map (fun k => (rightK k).length) := by
      rw [List.map_map]
      rfl
    rw [hmapEq]
    rw [StdHelperCommon.group_by (good.map Prod.fst) (fun k => (rightK k).length)]
    dsimp [goodKeys, goodPairs, rightLen]
    rw [List.map_map]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    have hlist : goodPairs.map Prod.fst = good.map Prod.fst := by
      dsimp [goodPairs]
      rw [List.map_map]
      rfl
    have hc := hcountGood k
    rw [hlist] at hc
    rw [← hc]
  have hsumVGood : (goodPairs.map (fun r => r.2 * (rightLen r.1 : Int))).sum =
      (goodKeys.map (fun k => ((leftRows k).map (fun (_, _, v) => v)).sum *
        (rightLen k : Int))).sum := by
    rw [TinylambOpt.ResearchProofs.November26.Tpcds.Goal_Q29.sum_perm (fun r : Nat × Int => r.2 * (rightLen r.1 : Int)) hperm]
    rw [List.map_flatMap, sumFlatMapInt]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    exact hbucketV k
  have hsumRGood : (goodPairs.map (fun r => rightSum r.1)).sum =
      (goodKeys.map (fun k => ((leftRows k).length : Int) * rightSum k)).sum := by
    rw [TinylambOpt.ResearchProofs.November26.Tpcds.Goal_Q29.sum_perm (fun r : Nat × Int => rightSum r.1) hperm]
    rw [List.map_flatMap, sumFlatMapInt]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    have hmap : (bucket k).map (fun r => rightSum r.1) =
        (bucket k).map (fun _ => rightSum k) := by
      apply List.map_congr_left
      intro r hr
      have hmem : r ∈ goodPairs ∧ r.1 == k := by simpa [bucket] using hr
      rw [beq_iff_eq.mp hmem.2]
    rw [hmap]
    exact hbucketR k
  have hsumVJoined : ((let joined := left.flatMap (fun (kL, gL, vL) =>
        (right.filter (fun (kR, _) => decide (kL = kR))).map
          (fun (_, vR) => (gL, vL, vR)))
      joined.filter (fun (gL, _, _) => decide (gL = g))).map
        (fun (_, vL, _) => vL)).sum =
      (goodKeys.map (fun k => ((leftRows k).map (fun (_, _, v) => v)).sum *
        (rightLen k : Int))).sum := by
    rw [hjoin]
    simp only [List.map_flatMap, Function.comp_apply]
    rw [sumFlatMapInt]
    have hrowMap : good.map (fun row =>
        (((rightK row.1).map (fun (_, vR) => (g, row.2.2, vR))).map
          (fun (_, vL, _) => vL)).sum) =
        good.map (fun row => row.2.2 * (rightLen row.1 : Int)) := by
      apply List.map_congr_left
      intro row hrow
      have hrowmap : ((rightK row.1).map (fun (_, vR) => (g, row.2.2, vR))).map
          (fun (_, vL, _) => vL) = List.replicate (rightLen row.1) row.2.2 := by
        dsimp [rightK, rightLen]
        rw [List.map_map]
        have hcomp : ((fun x : Nat × Int × Int => x.2.fst) ∘
            (fun x : Nat × Int => (g, row.2.2, x.2))) = (fun _ : Nat × Int => row.2.2) := by
          funext x
          rfl
        rw [hcomp, List.map_const']
      rw [hrowmap, replicateSumInt, Int.mul_comm]
    rw [hrowMap]
    have hgoodEq : good.map (fun row => row.2.2 * (rightLen row.1 : Int)) =
        goodPairs.map (fun r => r.2 * (rightLen r.1 : Int)) := by
      dsimp [goodPairs]
      rw [List.map_map]
      rfl
    rw [hgoodEq]
    rw [hsumVGood]
  have hsumRJoined : ((let joined := left.flatMap (fun (kL, gL, vL) =>
        (right.filter (fun (kR, _) => decide (kL = kR))).map
          (fun (_, vR) => (gL, vL, vR)))
      joined.filter (fun (gL, _, _) => decide (gL = g))).map
        (fun (_, _, vR) => vR)).sum =
      (goodKeys.map (fun k => ((leftRows k).length : Int) * rightSum k)).sum := by
    rw [hjoin]
    simp only [List.map_flatMap, Function.comp_apply]
    rw [sumFlatMapInt]
    have hrowMap : good.map (fun row =>
        (((rightK row.1).map (fun (_, vR) => (g, row.2.2, vR))).map
          (fun (_, _, vR) => vR)).sum) =
        good.map (fun row => rightSum row.1) := by
      apply List.map_congr_left
      intro row hrow
      rw [List.map_map]
      have hcomp : ((fun x : Nat × Int × Int => x.2.snd) ∘
          (fun x : Nat × Int => (g, row.2.2, x.2))) = (fun x : Nat × Int => x.2) := by
        funext x
        rfl
      rw [hcomp]
    rw [hrowMap]
    have hgoodEq : good.map (fun row => rightSum row.1) =
        goodPairs.map (fun r => rightSum r.1) := by
      dsimp [goodPairs]
      rw [List.map_map]
      rfl
    rw [hgoodEq]
    rw [hsumRGood]
  have hsumKeysCount : (keys.map (fun k => (leftRows k).length * rightLen k)).sum =
      (goodKeys.map (fun k => (leftRows k).length * rightLen k)).sum := by
    exact (TinylambOpt.ResearchProofs.SharedPairs.Sig_ab28f35420.V1.sum_eraseDups_eq_of_mem_zero
      (fun k => (leftRows k).length * rightLen k) goodKeys keys
      (TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d.V1.bip_nodup_eraseDups _) (TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d.V1.bip_nodup_eraseDups _) hsubKeys
      (by intro k hk hknot; simp [hzeroList k hk hknot])).symm
  have hsumKeysV : (keys.map (fun k => ((leftRows k).map (fun (_, _, v) => v)).sum *
      (rightLen k : Int))).sum =
      (goodKeys.map (fun k => ((leftRows k).map (fun (_, _, v) => v)).sum *
        (rightLen k : Int))).sum := by
    exact (TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87.V1.sum_subset_of_vanish
      (fun k => ((leftRows k).map (fun (_, _, v) => v)).sum * (rightLen k : Int)) keys
      (TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d.V1.bip_nodup_eraseDups _) goodKeys (TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d.V1.bip_nodup_eraseDups _) hsubKeys
      (by intro k hk hknot; simp [hzeroList k hk hknot])).symm
  have hsumKeysR : (keys.map (fun k => ((leftRows k).length : Int) * rightSum k)).sum =
      (goodKeys.map (fun k => ((leftRows k).length : Int) * rightSum k)).sum := by
    exact (TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87.V1.sum_subset_of_vanish
      (fun k => ((leftRows k).length : Int) * rightSum k) keys
      (TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d.V1.bip_nodup_eraseDups _) goodKeys (TinylambOpt.ResearchProofs.SharedPairs.Sig_64a776aa5d.V1.bip_nodup_eraseDups _) hsubKeys
      (by intro k hk hknot; simp [hzeroList k hk hknot])).symm
  refine ⟨?_, ?_, ?_⟩
  · rw [hsumKeysCount, ← hcountJoined]
  · rw [hsumKeysV, ← hsumVJoined]
  · rw [hsumKeysR, ← hsumRJoined]

theorem bloomFilterBlockPruningSound :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.BloomFilterBlockPruningSound.Goal := by
  intro build probe bloom hbuild
  dsimp only
  induction probe with
  | nil => simp
  | cons p ps ih =>
      by_cases hp : bloom p.1 = true
      · simp [hp, ih]
      · have hno : build.filter (fun (kb, _) => decide (kb = p.1)) = [] := by
          apply List.eq_nil_iff_forall_not_mem.mpr
          intro r hr
          rw [List.mem_filter] at hr
          have hb := hbuild r hr.1
          have hkeq : r.1 = p.1 := of_decide_eq_true hr.2
          rw [hkeq] at hb
          exact hp hb
        simp [hp, hno, ih]

theorem constantFilterGroupKeyElimination :
    TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs.ConstantFilterGroupKeyElimination.Goal := by
  intro rows c
  dsimp only
  have hmap : (rows.filter (fun r => decide (r.1 = c))).map Prod.fst =
      List.replicate (rows.filter (fun r => decide (r.1 = c))).length c := by
    induction rows with
    | nil => simp
    | cons r rs ih =>
        by_cases hr : r.1 = c <;> simp [hr, ih, List.replicate_succ]
  constructor
  · intro hm
    simp [hm]
  · intro hm
    have hlen : 0 < (rows.filter (fun r => decide (r.1 = c))).length := by
      rw [List.length_pos_iff]
      intro hnil
      exact hm hnil
    rw [hmap]
    have herase : (List.replicate (rows.filter (fun r => decide (r.1 = c))).length c).eraseDups = [c] := by
      cases hlen' : (rows.filter (fun r => decide (r.1 = c))).length with
      | zero => omega
      | succ n => simp [List.replicate, List.eraseDups_cons]
    refine ⟨herase, ?_, ?_⟩
    · simp [List.filter_filter]
    · simp [List.filter_filter]

end TinylambOpt.ResearchProofs.SF30ScalingAndJoinCliffs
