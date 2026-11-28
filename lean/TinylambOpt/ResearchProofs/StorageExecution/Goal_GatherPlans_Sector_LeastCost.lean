import TinylambOpt.ResearchProofs.SharedPairs.Pair_cc53e94f7b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_81479beba7
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `Sector.LeastCost` — `∀ (shift startup : Nat), leastCost (price shift startup)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_Sector_LeastCost
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cc53e94f7b.V1 (coverMin_le pairwise_lt_of_le_nodup parts_endpoints points_mem)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_81479beba7.V1 (Parts bcBody bcRun bcRun_spec bcStep bcStep_val bc_loop boundaryCost_eq_seg coverMin coverMin_attained covers_nonempty edgeAt pairwise_head?_le parts_covers parts_covers_aux parts_first_split seg)

open TinylambOpt.ResearchGoals.StorageExecution
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.Sector

private theorem eraseDups_nodup {α : Type} [BEq α] [LawfulBEq α] (xs : List α) :
    xs.eraseDups.Nodup := by
  cases xs with
  | nil => simp
  | cons x xs =>
    rw [List.eraseDups_cons, List.nodup_cons]
    constructor
    · intro hx
      have hxf : x ∈ List.filter (fun b => !b == x) xs := List.mem_eraseDups.mp hx
      have hx' := List.mem_filter.mp hxf
      have hxx : x ∈ xs.eraseDups := List.mem_eraseDups.mpr hx'.1
      have hbeq : (x == x) = true := by simp
      simp [hbeq] at hx'
    · exact eraseDups_nodup (List.filter (fun b => !b == x) xs)
termination_by xs.length
decreasing_by
  exact Nat.lt_succ_of_le (List.length_filter_le (fun b => !b == x) xs)


private theorem points_nodup (xs : List Nat) : (points xs).Nodup := by
  unfold points
  exact (List.mergeSort_perm xs.eraseDups (fun a b : Nat => a ≤ b)).nodup_iff.mpr
    (eraseDups_nodup xs)


private theorem points_sorted (xs : List Nat) :
    (points xs).Pairwise (fun a b => a < b) := by
  unfold points
  refine pairwise_lt_of_le_nodup ?_ ?_
  · have hs := List.pairwise_mergeSort
      (le := fun a b : Nat => decide (a ≤ b))
      (trans := fun a b c hab hbc => by
        simpa only [decide_eq_true_eq] using Nat.le_trans
          (of_decide_eq_true hab) (of_decide_eq_true hbc))
      (total := fun a b => by
        rcases Nat.le_total a b with h | h
        · simp [h]
        · simp [h])
      xs.eraseDups
    simpa only [decide_eq_true_eq] using hs
  · exact (List.mergeSort_perm xs.eraseDups (fun a b : Nat => a ≤ b)).nodup_iff.mpr
      (eraseDups_nodup xs)




private theorem covers_parts {xs : List Nat} {ps : List Extent}
    (h : ps ∈ covers xs) : Parts xs ps := by
  induction xs generalizing ps with
  | nil =>
    simp only [covers, List.mem_singleton] at h
    subst ps
    exact .nil
  | cons x xs ih =>
    change ps ∈ (covers xs).flatMap (fun q => match q with
      | [] => [[(x, x)]]
      | (_, b) :: rest => [(x, x) :: q, (x, b) :: rest]) at h
    rw [List.mem_flatMap] at h
    obtain ⟨q, hq, hps⟩ := h
    cases q with
    | nil =>
      simp only [covers, List.mem_singleton] at hps
      have hxs : xs = [] := by
        cases xs with
        | nil => rfl
        | cons y ys =>
          rw [covers, List.mem_flatMap] at hq
          obtain ⟨q, hq, hnil⟩ := hq
          cases q <;> simp_all
      subst xs
      subst ps
      exact .singleton x [] [] .nil
    | cons e rest =>
      simp only [covers] at hps
      rw [List.mem_cons] at hps
      rcases hps with hps | hps
      · subst ps
        exact .singleton x xs (e :: rest) (ih hq)
      · rw [List.mem_singleton] at hps
        subst ps
        obtain ⟨d, hd, hrest⟩ := parts_first_split (ih hq)
        exact .bridge x xs d e.2 rest hd hrest



private theorem covers_iff_parts {xs : List Nat} {ps : List Extent} :
    ps ∈ covers xs ↔ Parts xs ps :=
  ⟨covers_parts, parts_covers⟩














private theorem choose_mem_covers (f : Price) (xs : List Nat)
    (hne : covers (points xs) ≠ []) : choose f xs ∈ covers (points xs) := by
  unfold choose
  let le := fun a b => decide (cost f a ≤ cost f b)
  have hperm := List.mergeSort_perm (covers (points xs)) le
  have hne' : (covers (points xs)).mergeSort le ≠ [] := by
    intro h
    have := hperm.symm.length_eq
    rw [h] at this
    simp at this
    exact hne this
  cases h : (covers (points xs)).mergeSort le with
  | nil => exact absurd h hne'
  | cons hd tl =>
    have hmem : hd ∈ (covers (points xs)).mergeSort le := by simp [h]
    rw [List.mem_mergeSort] at hmem
    simpa [le, h] using hmem

private theorem choose_le (f : Price) (xs : List Nat) (ps : List Extent)
    (hmem : ps ∈ covers (points xs)) : cost f (choose f xs) ≤ cost f ps := by
  unfold choose
  let le := fun a b => decide (cost f a ≤ cost f b)
  have hpair : List.Pairwise (fun a b => le a b = true)
      ((covers (points xs)).mergeSort le) := by
    apply List.pairwise_mergeSort
    · intro a b c hab hbc
      simp only [le, decide_eq_true_eq] at hab hbc ⊢
      exact Nat.le_trans hab hbc
    · intro a b
      simp only [le, Bool.or_eq_true, decide_eq_true_eq]
      exact Nat.le_total (cost f a) (cost f b)
  have hmem' : ps ∈ (covers (points xs)).mergeSort le := List.mem_mergeSort.mpr hmem
  cases h : (covers (points xs)).mergeSort le with
  | nil => simp [h] at hmem'
  | cons hd tl =>
    simp only [h, List.head?_cons, Option.getD_some]
    have hle := pairwise_head?_le (fun x => by simp [le]) hpair
      (show ((covers (points xs)).mergeSort le).head? = some hd by simp [h]) hmem'
    simpa only [le, decide_eq_true_eq] using hle

private theorem choose_cost_eq_coverMin (f : Price) (xs : List Nat) :
    cost f (choose f xs) = coverMin f (points xs) := by
  apply Nat.le_antisymm
  · obtain ⟨ps, hps, hcost⟩ := coverMin_attained (f := f) (xs := points xs)
    rw [← hcost]
    exact choose_le f xs ps hps
  · have hne : covers (points xs) ≠ [] := by
      obtain ⟨ps, hps⟩ := covers_nonempty (points xs)
      intro h
      simp [h] at hps
    exact coverMin_le (choose_mem_covers f xs hne)

private def coverCost (f : Price) : List Nat → Nat
  | [] => 0
  | x :: rest =>
      ((List.range (rest.length + 1)).map (fun d =>
        f x ((x :: rest)[d]?.getD x) + coverCost f (rest.drop d))).min?.getD 0
termination_by xs => xs.length
decreasing_by
  simp [List.length_drop]
  omega

private theorem coverCost_eq_coverMin (f : Price) (xs : List Nat) :
    coverCost f xs = coverMin f xs := by
  induction hlen : xs.length using Nat.strongRecOn generalizing xs with
  | ind n ih =>
    cases xs with
    | nil => simp [coverCost, coverMin, covers, cost]
    | cons x rest =>
      let L := (List.range (rest.length + 1)).map (fun d =>
        f x ((x :: rest)[d]?.getD x) + coverCost f (rest.drop d))
      have hlt_rest : rest.length < (x :: rest).length := by simp
      rw [hlen] at hlt_rest
      have ih_rest : coverCost f rest = coverMin f rest :=
        ih rest.length hlt_rest rest rfl
      have ih_drop (d : Nat) : coverCost f (rest.drop d) = coverMin f (rest.drop d) := by
        have hlt : (rest.drop d).length < (x :: rest).length := by
          simp [List.length_drop]
          omega
        rw [hlen] at hlt
        exact ih (rest.drop d).length hlt (rest.drop d) rfl
      have hLne : L ≠ [] := by simp [L]
      have hmemL (d : Nat) (hd : d < rest.length + 1) :
          f x ((x :: rest)[d]?.getD x) + coverCost f (rest.drop d) ∈ L := by
        simp only [L, List.mem_map]
        exact ⟨d, List.mem_range.mpr hd, rfl⟩
      have hdef : coverCost f (x :: rest) = L.min?.getD 0 := by simp [coverCost, L]
      have hmin_le (d : Nat) (hd : d < rest.length + 1) :
          coverCost f (x :: rest) ≤
            f x ((x :: rest)[d]?.getD x) + coverCost f (rest.drop d) := by
        rw [hdef]
        cases hm : L.min? with
        | none => exact False.elim (hLne (List.min?_eq_none_iff.mp hm))
        | some m => exact (List.min?_eq_some_iff.mp hm).2 _ (hmemL d hd)
      have hmin_attained :
          ∃ d, d < rest.length + 1 ∧
            f x ((x :: rest)[d]?.getD x) + coverCost f (rest.drop d) =
              coverCost f (x :: rest) := by
        rw [hdef]
        cases hm : L.min? with
        | none => exact False.elim (hLne (List.min?_eq_none_iff.mp hm))
        | some m =>
          have hm_mem : m ∈ L := (List.min?_eq_some_iff.mp hm).1
          rw [List.mem_map] at hm_mem
          obtain ⟨d, hd, hdeq⟩ := hm_mem
          exact ⟨d, List.mem_range.mp hd, by simpa using hdeq⟩
      apply Nat.le_antisymm
      · obtain ⟨ps, hps, hcost⟩ := coverMin_attained (f := f) (xs := x :: rest)
        have hparts := covers_parts hps
        cases hparts with
        | singleton x' xs' qs hqs =>
          have hle1 := hmin_le 0 (by simp)
          simp only [List.getElem?_cons_zero, Option.getD_some, List.drop_zero] at hle1
          rw [ih_rest] at hle1
          calc
            coverCost f (x :: rest) ≤ f x x + coverMin f rest := hle1
            _ ≤ f x x + cost f qs := Nat.add_le_add_left (coverMin_le (parts_covers hqs)) _
            _ = cost f ((x, x) :: qs) := by simp [cost]
            _ = coverMin f (x :: rest) := hcost
        | bridge x' xs' d b qs hget hqs =>
          have hdlt : d < rest.length := by
            obtain ⟨hdlt, _⟩ := List.getElem?_eq_some_iff.mp hget
            exact hdlt
          have hxd : (x :: rest)[d + 1]? = some b := by simp [hget]
          have hle1 := hmin_le (d + 1) (by omega)
          rw [hxd] at hle1
          simp only [Option.getD_some] at hle1
          rw [ih_drop (d + 1)] at hle1
          calc
            coverCost f (x :: rest) ≤ f x b + coverMin f (rest.drop (d + 1)) := hle1
            _ ≤ f x b + cost f qs := Nat.add_le_add_left (coverMin_le (parts_covers hqs)) _
            _ = cost f ((x, b) :: qs) := by simp [cost]
            _ = coverMin f (x :: rest) := hcost
      · obtain ⟨d, hdlt, hdeq⟩ := hmin_attained
        cases d with
        | zero =>
          simp only [List.getElem?_cons_zero, Option.getD_some, List.drop_zero] at hdeq
          obtain ⟨qs, hqs, hqcost⟩ := coverMin_attained (f := f) (xs := rest)
          have hmem : (x, x) :: qs ∈ covers (x :: rest) :=
            parts_covers (Parts.singleton x rest qs (covers_parts hqs))
          have hcostcov : cost f ((x, x) :: qs) = coverCost f (x :: rest) := by
            rw [show cost f ((x, x) :: qs) = f x x + cost f qs by simp [cost]]
            rw [hqcost, ← ih_rest]
            exact hdeq
          rw [← hcostcov]
          exact coverMin_le hmem
        | succ e =>
          have helt : e < rest.length := by omega
          have hget : rest[e]? = some (rest[e]?.getD x) := by
            rw [List.getElem?_eq_some_iff]
            refine ⟨helt, ?_⟩
            simp [List.getElem?_eq_some_iff, helt]
          have hxd : (x :: rest)[e + 1]? = rest[e]? := by simp
          have hdeq' : f x (rest[e]?.getD x) + coverCost f (rest.drop (e + 1)) =
              coverCost f (x :: rest) := by
            rw [hxd] at hdeq
            exact hdeq
          obtain ⟨qs, hqs, hqcost⟩ :=
            coverMin_attained (f := f) (xs := rest.drop (e + 1))
          have hmem : (x, rest[e]?.getD x) :: qs ∈ covers (x :: rest) :=
            parts_covers
              (Parts.bridge x rest e (rest[e]?.getD x) qs hget (covers_parts hqs))
          have hcostcov : cost f ((x, rest[e]?.getD x) :: qs) =
              coverCost f (x :: rest) := by
            rw [show cost f ((x, rest[e]?.getD x) :: qs) =
                f x (rest[e]?.getD x) + cost f qs by simp [cost]]
            rw [hqcost, ← ih_drop (e + 1)]
            exact hdeq'
          rw [← hcostcov]
          exact coverMin_le hmem


private theorem seg_eq_coverCost (f : Price) (ks : List Nat) (off : Nat) :
    seg (ks.drop off).length off (edgeAt f ks) = coverCost f (ks.drop off) := by
  induction hlen : (ks.drop off).length using Nat.strongRecOn generalizing off with
  | ind n ih =>
    cases hdrop0 : ks.drop off with
    | nil =>
      have hn0 : n = 0 := by rw [← hlen, hdrop0]; simp
      rw [hn0]
      simp [seg, coverCost]
    | cons x rest =>
      have ih_drop (d : Nat) :
          seg (ks.drop (off + d + 1)).length (off + d + 1) (edgeAt f ks) =
            coverCost f (ks.drop (off + d + 1)) := by
        apply ih (ks.drop (off + d + 1)).length
        · have hdd : ks.drop (off + d + 1) = (ks.drop off).drop (d + 1) := by
            simpa [Nat.add_assoc] using
              (List.drop_drop (xs := ks) (i := off) (j := d + 1)).symm
          have hle : (ks.drop (off + d + 1)).length ≤ (ks.drop off).length - (d + 1) := by
            rw [hdd, List.length_drop]
            omega
          have hpos : 1 ≤ (ks.drop off).length := by rw [hdrop0]; simp
          omega
        · rfl
      have hxget : ks[off]? = some x := by simpa using (show (ks.drop off)[0]? = some x by simp [hdrop0])
      rw [← hlen, hdrop0]
      change seg (rest.length + 1) off (edgeAt f ks) = coverCost f (x :: rest)
      rw [seg, coverCost]
      apply congrArg (fun ys : List Nat => ys.min?.getD 0)
      apply List.map_congr_left
      intro d hdmem
      have hdlt : d < rest.length + 1 := List.mem_range.mp hdmem
      have hgeteq : ks[off + d]? = (x :: rest)[d]? := by
        have ht := List.getElem?_drop (xs := ks) (i := off) (j := d)
        simpa [hdrop0] using ht.symm
      have hcase : (x :: rest)[d]? = some ((x :: rest)[d]?.getD x) := by
        rw [List.getElem?_eq_some_iff]
        refine ⟨?_, ?_⟩
        · simpa [hdrop0] using hdlt
        · have hdlt' : d < (x :: rest).length := by simpa [hdrop0] using hdlt
          rw [List.getElem?_eq_getElem hdlt']
          simp
      have hlast : ks[off + d]?.getD 0 = (x :: rest)[d]?.getD x := by
        rw [hgeteq, hcase]
        simp
      have hdd' : ks.drop (off + d + 1) = (ks.drop off).drop (d + 1) := by
        simpa [Nat.add_assoc] using
          (List.drop_drop (i := d + 1) (j := off) (l := ks)).symm
      have hdrop : ks.drop (off + d + 1) = rest.drop d := by
        rw [hdd', hdrop0]
        simp
      have hseg := ih_drop d
      rw [hdrop] at hseg
      rw [List.length_drop] at hseg
      simp only [edgeAt, hxget, Option.getD_some]
      have hidx : off + d + 1 - 1 = off + d := by omega
      rw [hidx, hlast, hseg]

private theorem dp_eq_coverMin (f : Price) (ks : List Nat) : dp f ks = coverMin f ks := by
  unfold dp
  rw [boundaryCost_eq_seg]
  rw [List.size_toArray]
  have hedge : (fun a b => f (ks.toArray[a]?.getD 0) (ks.toArray[b - 1]?.getD 0)) =
      edgeAt f ks := by
    funext a b
    simp [edgeAt, List.getElem?_toArray]
  rw [hedge]
  simpa [coverCost_eq_coverMin] using (seg_eq_coverCost f ks 0)

private theorem leastCost_any (f : Price) : leastCost f := by
  intro xs
  change dp f (points xs) = cost f (choose f xs)
  rw [dp_eq_coverMin, choose_cost_eq_coverMin]

theorem sound_LeastCost : Sector.LeastCost.Goal := by
  intro shift startup
  exact leastCost_any (price shift startup)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_Sector_LeastCost
