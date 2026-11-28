import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.StdHelperCommon

set_option maxHeartbeats 0
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.StorageExecution.Common_GatherPlans
open TinylambOpt.ResearchProofs.StdHelperCommon
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

def baseCost (f : Price) (ps : List Extent) : Nat :=
  (ps.map (fun (a, b) => f a b)).sum

def coverMin (f : Price) (xs : List Nat) : Nat :=
  ((covers xs).map (cost f)).min?.getD 0

def edgeAt (f : Price) (ks : List Nat) (a b : Nat) : Nat :=
  f (ks[a]?.getD 0) (ks[b - 1]?.getD 0)

def flat (ps : List Extent) : List Nat :=
  ps.flatMap (fun (a, b) => (List.range (b + 1 - a)).map (fun i => a + i))

theorem bcRun_spec (n : Nat) (edge : Nat → Nat → Nat) (done r : Nat)
    (suffix : Array Nat) (hsum : done + r = n)
    (hsize : suffix.size = done + 1)
    (hval : ∀ i, i ≤ done → suffix[i]? = some (seg i (n - i) edge)) :
    (bcRun n edge done r suffix).size = n + 1 ∧
      ∀ i, i ≤ n → (bcRun n edge done r suffix)[i]? = some (seg i (n - i) edge) := by
  induction r generalizing done suffix with
  | zero =>
    have hdn : done = n := by omega
    subst done
    simpa only [bcRun] using
      (show suffix.size = n + 1 ∧ ∀ i, i ≤ n →
        suffix[i]? = some (seg i (n - i) edge) from ⟨hsize, fun i hi => hval i hi⟩)
  | succ r ih =>
    have hs' : (bcStep n edge done suffix).size = done + 2 := by
      simp [bcStep, Array.size_push, hsize]
    have hv' : ∀ i, i ≤ done + 1 →
        (bcStep n edge done suffix)[i]? = some (seg i (n - i) edge) := by
      intro i hi
      rw [bcStep_val n edge done suffix (by omega) hval, Array.getElem?_push]
      by_cases heq : i = suffix.size
      · simp [heq, hsize]
      · rw [if_neg heq]
        exact hval i (by omega)
    simpa only [bcRun] using
      ih (done + 1) (bcStep n edge done suffix) (by omega) hs' hv'

theorem capped_relax (f : Price) (xs : List Nat) {a b : Nat} (hab : a ≤ b) {n : Nat}
    (h : bestCapped f xs a = some n) : ∃ m ≤ n, bestCapped f xs b = some m := by
  let base : List (List Extent) := covers (points xs)
  let capA : List Extent → Bool := fun ps => ps.all (fun (u, v) => span u v ≤ a)
  let capB : List Extent → Bool := fun ps => ps.all (fun (u, v) => span u v ≤ b)
  have hmA : ((base.filter capA).map (cost f)).min? = some n := by
    simpa [bestCapped, base, capA] using h
  rcases (List.min?_eq_some_iff.mp hmA) with ⟨hnmem, hnmin⟩
  rcases (List.mem_map.mp hnmem) with ⟨ps, hpsA, hcost⟩
  have hpsBase : ps ∈ base := (List.mem_filter.mp hpsA).1
  have hpsAc : capA ps = true := (List.mem_filter.mp hpsA).2
  have hpsAc' : ∀ e ∈ ps, span e.1 e.2 ≤ a := by
    have hall : ∀ e ∈ ps, (fun (u, v) => span u v ≤ a) e = true := by
      exact List.all_eq_true.mp (by simpa [capA] using hpsAc)
    intro e he
    simpa using hall e he
  have hpsBc : capB ps = true := by
    change ps.all (fun (u, v) => span u v ≤ b) = true
    rw [List.all_eq_true]
    intro e he
    simpa using (Nat.le_trans (hpsAc' e he) hab)
  have hpsBmem : ps ∈ base.filter capB := List.mem_filter.mpr ⟨hpsBase, hpsBc⟩
  have hnmemB : n ∈ (base.filter capB).map (cost f) :=
    List.mem_map.mpr ⟨ps, hpsBmem, hcost⟩
  cases hminB : ((base.filter capB).map (cost f)).min? with
  | none =>
      have hempty : (base.filter capB).map (cost f) = [] := List.min?_eq_none_iff.mp hminB
      exact False.elim ((List.ne_nil_of_mem hnmemB) hempty)
  | some m =>
      refine ⟨m, ?_, ?_⟩
      · exact (List.min?_eq_some_iff.mp hminB).2 n hnmemB
      · simpa [bestCapped, base, capB] using hminB

theorem choose_le (f : Price) (xs : List Nat) (ps : List Extent)
    (hmem : ps ∈ covers (points xs)) :
    cost f (choose f xs) ≤ cost f ps := by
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
  | nil =>
    simp [h] at hmem'
  | cons hd tl =>
    simp only [List.head?_cons, Option.getD_some]
    have hle := pairwise_head?_le (fun x => by simp [le]) hpair
      (show ((covers (points xs)).mergeSort le).head? = some hd by simp [h]) hmem'
    simp only [le, decide_eq_true_eq] at hle
    exact hle

theorem choose_mem_covers (f : Price) (xs : List Nat) (hne : covers (points xs) ≠ []) :
    choose f xs ∈ covers (points xs) := by
  unfold choose
  have hperm := List.mergeSort_perm (covers (points xs)) (fun a b => decide (cost f a ≤ cost f b))
  have hne' : (covers (points xs)).mergeSort (fun a b => decide (cost f a ≤ cost f b)) ≠ [] := by
    intro h
    have := hperm.symm.length_eq
    rw [h] at this
    simp at this
    exact hne this
  cases h : (covers (points xs)).mergeSort (fun a b => decide (cost f a ≤ cost f b)) with
  | nil => exact absurd h hne'
  | cons hd tl =>
    have hmem : hd ∈ (covers (points xs)).mergeSort (fun a b => decide (cost f a ≤ cost f b)) := by
      simp [h]
    rw [List.mem_mergeSort] at hmem
    simpa [h] using hmem

theorem cost_add_shift (d : Nat) (g : Price) (ps : List Extent) :
    cost (fun a b => d + g a b) ps = ps.length * d + cost g ps := by
  induction ps with
  | nil => simp [cost]
  | cons e ps ih =>
    rcases e with ⟨a, b⟩
    simp only [cost, List.map_cons, List.sum_cons, List.length_cons] at ih ⊢
    rw [Nat.succ_mul]
    omega

theorem covers_endpoints : ∀ (ys : List Nat) (ps : List Extent),
    ps ∈ covers ys → ∀ e ∈ ps, e.1 ∈ ys ∧ e.2 ∈ ys := by
  intro ys
  induction ys with
  | nil =>
      intro ps hps e he
      simp only [covers, List.mem_singleton] at hps
      subst ps
      simp at he
  | cons y ys ih =>
      intro ps hps e he
      change ps ∈ (covers ys).flatMap (fun q => match q with
        | [] => [[(y, y)]]
        | (_, b) :: rest => [(y, y) :: q, (y, b) :: rest]) at hps
      rw [List.mem_flatMap] at hps
      obtain ⟨q, hq, hmem⟩ := hps
      cases q with
      | nil =>
          simp only [List.mem_singleton] at hmem
          subst ps
          simp at he
          subst e
          exact ⟨by simp, by simp⟩
      | cons f rest =>
          simp at hmem
          rcases hmem with rfl | rfl
          · rcases List.mem_cons.mp he with heq | he
            · subst e
              exact ⟨by simp, by simp⟩
            · obtain ⟨h1, h2⟩ := ih (f :: rest) hq e he
              exact ⟨List.mem_cons_of_mem y h1, List.mem_cons_of_mem y h2⟩
          · have hbmem : f.2 ∈ ys := (ih (f :: rest) hq f (by simp)).2
            rcases List.mem_cons.mp he with heq | he
            · subst e
              exact ⟨by simp, List.mem_cons_of_mem y hbmem⟩
            · obtain ⟨h1, h2⟩ := ih (f :: rest) hq e (List.mem_cons_of_mem f he)
              exact ⟨List.mem_cons_of_mem y h1, List.mem_cons_of_mem y h2⟩

theorem covers_full_mem : (xs : List Nat) → xs ≠ [] →
    [(xs.head?.getD 0, xs.getLast?.getD 0)] ∈ covers xs
  | [], h => by cases h rfl
  | [x], _ => by simp [covers]
  | x :: y :: ys, _ => by
    have ih := covers_full_mem (y :: ys) (by simp)
    rw [covers]
    simp only [List.mem_flatMap]
    refine ⟨[((y :: ys).head?.getD 0, (y :: ys).getLast?.getD 0)], ⟨ih, ?_⟩⟩
    simp [List.head?, List.getLast?]

theorem covers_mem_nil {xs : List Nat} : [] ∈ covers xs ↔ xs = [] := by
  cases xs with
  | nil => simp [covers]
  | cons x xs =>
    rw [covers, List.mem_flatMap]
    constructor
    · intro h
      obtain ⟨q, hq, hmem⟩ := h
      cases q <;> simp at hmem
    · intro h
      simp at h

theorem covers_nil_iff (ys : List Nat) : ([] : List Extent) ∈ covers ys ↔ ys = [] := by
  induction ys with
  | nil => simp [covers]
  | cons y ys ih =>
      rw [covers, List.mem_flatMap]
      constructor
      · rintro ⟨q, hq, hmem⟩
        cases q <;> simp at hmem
      · intro h
        simp at h

theorem covers_head : ∀ (ys : List Nat) (ps : List Extent),
    ps ∈ covers ys → ps.head?.map Prod.fst = ys.head? := by
  intro ys
  induction ys with
  | nil =>
      intro ps hps
      simp only [covers, List.mem_singleton] at hps
      subst ps
      rfl
  | cons y ys ih =>
      intro ps hps
      change ps ∈ (covers ys).flatMap (fun q => match q with
        | [] => [[(y, y)]]
        | (_, b) :: rest => [(y, y) :: q, (y, b) :: rest]) at hps
      rw [List.mem_flatMap] at hps
      obtain ⟨q, hq, hmem⟩ := hps
      cases q with
      | nil =>
          have hys : ys = [] := (covers_nil_iff ys).mp hq
          subst ys
          simp only [List.mem_singleton] at hmem
          subst ps
          rfl
      | cons e rest =>
          rcases e with ⟨a, b⟩
          simp at hmem
          rcases hmem with rfl | rfl <;> rfl

theorem covers_cover : ∀ (ys : List Nat) (ps : List Extent),
    ys.Pairwise (fun a b => a ≤ b) → ps ∈ covers ys →
    ∀ z ∈ ys, ∃ a b : Nat, (a, b) ∈ ps ∧ a ≤ z ∧ z ≤ b := by
  intro ys
  induction ys with
  | nil =>
      intro ps hpair hps z hz
      simp at hz
  | cons y ys ih =>
      intro ps hpair hps z hz
      have hpair_y := (List.pairwise_cons.mp hpair).1
      have hpair_tail := (List.pairwise_cons.mp hpair).2
      change ps ∈ (covers ys).flatMap (fun q => match q with
        | [] => [[(y, y)]]
        | (_, b) :: rest => [(y, y) :: q, (y, b) :: rest]) at hps
      rw [List.mem_flatMap] at hps
      obtain ⟨q, hq, hmem⟩ := hps
      cases q with
      | nil =>
          have hys : ys = [] := (covers_nil_iff ys).mp hq
          subst ys
          simp only [List.mem_singleton] at hmem
          subst ps
          simp at hz
          subst z
          exact ⟨y, y, by simp, by omega, by omega⟩
      | cons e rest =>
          rcases e with ⟨a, b⟩
          simp at hmem
          rcases hmem with rfl | rfl
          · simp only [List.mem_cons] at hz
            rcases hz with rfl | hz
            · exact ⟨z, z, by simp, by omega, by omega⟩
            · obtain ⟨u, v, he, hu, hv⟩ := ih ((a, b) :: rest) hpair_tail hq z hz
              exact ⟨u, v, List.mem_cons_of_mem _ he, hu, hv⟩
          · have hheadq : ((a, b) :: rest).head?.map Prod.fst = ys.head? :=
              covers_head ys ((a, b) :: rest) hq
            simp only [List.head?_cons, Option.map_some] at hheadq
            have hbmem : b ∈ ys := (covers_endpoints ys ((a, b) :: rest) hq (a, b) (by simp)).2
            have hy_le_b : y ≤ b := hpair_y b hbmem
            simp only [List.mem_cons] at hz
            rcases hz with rfl | hz
            · exact ⟨z, b, by simp, by omega, by omega⟩
            · have hyshead : ys.head? = some a := hheadq.symm
              obtain ⟨tl, htl⟩ := List.head?_eq_some_iff.mp hyshead
              subst ys
              have hy_le_a : y ≤ a := hpair_y a (by simp)
              obtain ⟨u, v, he, hu, hv⟩ := ih ((a, b) :: rest) hpair_tail hq z hz
              simp only [List.mem_cons] at he
              rcases he with he | he
              · cases he
                exact ⟨y, b, by simp, by omega, hv⟩
              · exact ⟨u, v, List.mem_cons_of_mem _ he, hu, hv⟩

theorem covers_nonempty (xs : List Nat) : ∃ ps, ps ∈ covers xs := by
  induction xs with
  | nil => exact ⟨[], by simp [covers]⟩
  | cons x xs ih =>
    obtain ⟨q, hq⟩ := ih
    cases q with
    | nil =>
      exact ⟨[(x, x)], by
        rw [covers]
        exact List.mem_flatMap.mpr ⟨[], hq, by simp⟩⟩
    | cons e rest =>
      exact ⟨(x, x) :: e :: rest, by
        rw [covers]
        exact List.mem_flatMap.mpr ⟨e :: rest, hq, by simp⟩⟩

theorem coverMin_attained {f : Price} {xs : List Nat} :
    ∃ ps, ps ∈ covers xs ∧ cost f ps = coverMin f xs := by
  obtain ⟨q, hq⟩ := covers_nonempty xs
  have hne : (covers xs).map (cost f) ≠ [] := by
    intro he
    have : cost f q ∈ (covers xs).map (cost f) := List.mem_map.mpr ⟨q, hq, rfl⟩
    simp [he] at this
  unfold coverMin
  cases hm : ((covers xs).map (cost f)).min? with
  | none => exact False.elim (hne (List.min?_eq_none_iff.mp hm))
  | some n =>
    obtain ⟨hn, _⟩ := List.min?_eq_some_iff.mp hm
    obtain ⟨ps, hps, rfl⟩ := List.mem_map.mp hn
    exact ⟨ps, hps, rfl⟩

theorem coverMin_le {f : Price} {xs : List Nat} {ps : List Extent}
    (h : ps ∈ covers xs) : coverMin f xs ≤ cost f ps := by
  obtain ⟨q, hq⟩ := covers_nonempty xs
  have hne : (covers xs).map (cost f) ≠ [] := by
    intro he
    have : cost f q ∈ (covers xs).map (cost f) := List.mem_map.mpr ⟨q, hq, rfl⟩
    simp [he] at this
  unfold coverMin
  cases hm : ((covers xs).map (cost f)).min? with
  | none => exact False.elim (hne (List.min?_eq_none_iff.mp hm))
  | some n =>
    exact (List.min?_eq_some_iff.mp hm).2 (cost f ps)
      (List.mem_map.mpr ⟨ps, h, rfl⟩)

theorem covers_pair (x y : Nat) : covers [x,y] = [[(x,x),(y,y)], [(x,y)]] := by
  simp [covers]

theorem covers_singleton_mem (xs : List Nat) :
    xs.map (fun k => (k, k)) ∈ covers xs := by
  induction xs with
  | nil => simp [covers]
  | cons x xs ih =>
    simp only [covers, List.mem_flatMap]
    refine ⟨xs.map (fun k => (k, k)), ih, ?_⟩
    cases hxs : xs.map (fun k => (k, k)) with
    | nil => simp [hxs]
    | cons hd tl => simp [hxs]

theorem lookup_eq_of_mem {l : List (Nat × Nat)} {k v : Nat}
    (hall : ∀ p ∈ l, p.1 = k → p.2 = v) (hmem : (k, v) ∈ l) :
    List.lookup k l = some v := by
  induction l with
  | nil => simp at hmem
  | cons p ps ih =>
      rcases p with ⟨a, w⟩
      rw [List.lookup_cons]
      by_cases hka : k == a
      · have hkea : k = a := by simpa using hka
        simp [hka]
        exact hall (a, w) (by simp) hkea.symm
      · have hkne : k ≠ a := by
          intro h
          subst a
          simp at hka
        simp [hka]
        apply ih
        · intro q hq hqk
          exact hall q (by simp [hq]) hqk
        · simpa [hkne] using hmem

theorem mem_flat_of_extent {ps : List Extent} {a b x : Nat}
    (he : (a, b) ∈ ps) (hlo : a ≤ x) (hhi : x ≤ b) : x ∈ flat ps := by
  rw [flat, List.mem_flatMap]
  refine ⟨(a, b), he, ?_⟩
  rw [List.mem_map]
  refine ⟨x - a, ?_, ?_⟩
  · rw [List.mem_range]
    omega
  · omega

theorem mem_tagged_of_flat {ps : List Extent} {src : Nat → Nat} {x : Nat}
    (hx : x ∈ flat ps) : (x, src x) ∈ tagged ps src := by
  rw [flat, List.mem_flatMap] at hx
  obtain ⟨⟨a, b⟩, he, hmem⟩ := hx
  rw [tagged, List.mem_flatMap]
  refine ⟨(a, b), he, ?_⟩
  rw [List.mem_map] at hmem ⊢
  obtain ⟨i, hi, hix⟩ := hmem
  refine ⟨i, hi, ?_⟩
  subst x
  rfl

theorem points_mem (xs : List Nat) (x : Nat) : x ∈ points xs ↔ x ∈ xs := by
  simp [points]

theorem points_nonempty {xs : List Nat} (hne : xs ≠ []) : points xs ≠ [] := by
  intro h
  have hperm : (List.eraseDups xs).mergeSort.Perm (List.eraseDups xs) := List.mergeSort_perm _ _
  have hempty : List.eraseDups xs = [] := by
    have hlen := hperm.symm.length_eq
    have h' : (List.eraseDups xs).mergeSort = [] := by simpa [points] using h
    rw [h'] at hlen
    exact List.eq_nil_of_length_eq_zero (by simpa using hlen)
  exact hne (List.eq_nil_iff_forall_not_mem.mpr (fun a ha => by
    have := List.mem_eraseDups.mpr ha
    simp [hempty] at this))

theorem points_pair (x y : Nat) (hxy : x < y) : points [x,y] = [x,y] := by
  unfold points
  have hne : y ≠ x := Nat.ne_of_gt hxy
  simp [List.eraseDups_cons, hne, List.mergeSort_pair, Nat.le_of_lt hxy]

theorem sum_pair_map (c : Nat) (f : Price) (ps : List Extent) :
    (ps.map (fun (a, b) => f a b + c * span a b)).sum =
      (ps.map (fun (a, b) => f a b)).sum +
        c * (ps.map (fun (a, b) => span a b)).sum := by
  induction ps with
  | nil => simp
  | cons p ps ih =>
      rcases p with ⟨a, b⟩
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      simp [Nat.mul_add, Nat.add_assoc, Nat.add_left_comm]

theorem tagged_mem (ps : List Extent) (src : Nat → Nat) (m : Nat)
    (h : ∃ e ∈ ps, e.1 ≤ m ∧ m ≤ e.2) : (m, src m) ∈ tagged ps src := by
  unfold tagged
  rw [List.mem_flatMap]
  rcases h with ⟨⟨a, b⟩, he, ham, hmb⟩
  refine ⟨(a, b), he, ?_⟩
  rw [List.mem_map]
  refine ⟨m - a, ?_, ?_⟩
  · rw [List.mem_range]
    omega
  · simp only [Prod.mk.injEq]
    constructor
    · omega
    · have ham' : a + (m - a) = m := by omega
      rw [ham']

theorem tagged_value (ps : List Extent) (src : Nat → Nat) (m w : Nat)
    (h : (m, w) ∈ tagged ps src) : w = src m := by
  unfold tagged at h
  rw [List.mem_flatMap] at h
  rcases h with ⟨⟨a, b⟩, he, hmem⟩
  rw [List.mem_map] at hmem
  rcases hmem with ⟨t, ht, hp⟩
  simp only [Prod.mk.injEq] at hp
  rcases hp with ⟨ham, hsw⟩
  subst m
  exact hsw.symm

theorem tagged_lookup (ps : List Extent) (src : Nat → Nat) (m : Nat)
    (h : ∃ e ∈ ps, e.1 ≤ m ∧ m ≤ e.2) :
    (tagged ps src).lookup m = some (src m) := by
  exact lookup_of_mem_of_value (tagged_mem ps src m h) (tagged_value ps src m)

theorem points_nodup (xs : List Nat) : (points xs).Nodup := by
  unfold points
  exact (List.mergeSort_perm xs.eraseDups (fun a b : Nat => a ≤ b)).nodup_iff.mpr
    (eraseDups_nodup xs)

theorem points_sorted (xs : List Nat) : (points xs).Pairwise (fun a b => a < b) := by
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

theorem points_append (xs ys : List Nat)
    (hxy : ∀ x ∈ xs, ∀ y ∈ ys, x < y) :
    points (xs ++ ys) = points xs ++ points ys := by
  apply eq_of_perm_of_pairwise_lt
  · unfold points
    rw [List.eraseDups_append, removeAll_eq_self_of_disjoint xs ys hxy]
    exact (List.mergeSort_perm _ _).trans
      ((List.mergeSort_perm _ _).append (List.mergeSort_perm _ _)).symm
  · exact points_sorted (xs ++ ys)
  · rw [List.pairwise_append]
    refine ⟨points_sorted xs, points_sorted ys, ?_⟩
    intro a ha b hb
    have ha' : a ∈ xs := points_mem xs a |>.mp ha
    have hb' : b ∈ ys := points_mem ys b |>.mp hb
    exact hxy a ha' b hb'

theorem cost_decomp (c : Nat) (f : Price) (ps : List Extent) :
    cost (fun l r => c * span l r + f l r) ps = (ps.map (fun (a, b) => f a b)).sum + c * used ps := by
  unfold cost used
  simpa [Nat.add_comm] using sum_pair_map c f ps

theorem covers_ne_nil (xs : List Nat) : covers xs ≠ [] := by
  obtain ⟨ps, hps⟩ := covers_nonempty xs
  intro h
  simp [h] at hps

end TinylambOpt.ResearchProofs.StorageExecution.Common_GatherPlans
