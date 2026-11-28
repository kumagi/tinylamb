import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
import TinylambOpt.ResearchProofs.StdHelperCommon

set_option maxHeartbeats 0
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.StorageExecution.Common_FrameSelection
open TinylambOpt.ResearchProofs.StdHelperCommon
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.Compression.Wire

def intervalEdge (f : Writer) (fee price : Nat) (xs : List Nat)
    (a b : Nat) : Nat :=
  fee + chosen f ((xs.drop a).take (b - a)) + price * (b - a) ^ 2

def objective (f : Writer) (fee price : Nat) (ps : List (List Nat)) : Nat :=
  charge f fee ps + price * seekWork ps

def blockCost (edge : Nat → Nat → Nat) (start : Nat) (bs : List (List Nat)) : Nat :=
  match bs with
  | [] => 0
  | b :: rest => edge start (start + b.length) + blockCost edge (start + b.length) rest

def segCost (f : Writer) (fee price : Nat) (xs : List Nat) (a b : Nat) : Nat :=
  fee + chosen f ((xs.drop a).take (b - a)) + price * (b - a) ^ 2

def obj (f : Writer) (fee price : Nat) (ps : List (List Nat)) : Nat :=
  charge f fee ps + price * seekWork ps

theorem charge_add_saved (f : Writer) (fee : Nat) (ps : List (List Nat)) :
    charge f fee ps + (ps.map (saved f)).sum =
      (ps.map (fun p => fee + chosen f p + saved f p)).sum := by
  induction ps with
  | nil => simp [charge]
  | cons p ps ih =>
      have ih' := ih
      simp only [charge, List.map_cons, List.sum_cons] at ih' ⊢
      omega

theorem charge_append (f : Writer) (fee : Nat) (ps qs : List (List Nat)) :
    charge f fee (ps ++ qs) = charge f fee ps + charge f fee qs := by
  unfold charge
  simp [List.map_append, List.sum_append]

theorem chosen_add_saved (f : Writer) (xs : List Nat) :
    chosen f xs + saved f xs = (raw xs).length := by
  unfold chosen saved
  simpa using min_add_sub_eq (frame f xs).length (raw xs).length

theorem forIn_yield_eq_foldl {α β : Type} (xs : List α) (init : β)
    (step : β → α → β) :
    Id.run (forIn xs init fun x s => pure (ForInStep.yield (step s x))) =
      xs.foldl step init := by
  induction xs generalizing init with
  | nil => rfl
  | cons x xs ih => simp [List.foldl_cons, ih]

theorem intervalEdge_shift (f : Writer) (fee price : Nat) (xs : List Nat)
    (k : Nat) :
    (fun a b => intervalEdge f fee price xs (k + a) (k + b)) =
      intervalEdge f fee price (xs.drop k) := by
  funext a b
  have hsub : k + b - (k + a) = b - a := by omega
  simp [intervalEdge, List.drop_drop, Nat.add_comm, hsub]

theorem little_len (n k : Nat) : (little n k).length = k := by
  simp [little]

theorem little_length (n k : Nat) : (little n k).length = k := by
  simp [little]

theorem mergeSort_head_min {α : Type} (le : α → α → Bool)
    (trans : ∀ a b c : α, le a b = true → le b c = true → le a c = true)
    (total : ∀ a b : α, (le a b || le b a) = true)
    {l : List α} {a : α} {t : List α} (h : l.mergeSort le = a :: t) :
    ∀ b ∈ l, le a b = true := by
  have hs := List.pairwise_mergeSort trans total l
  rw [h] at hs
  have hhead : ∀ b ∈ t, le a b = true := (List.pairwise_cons.mp hs).1
  intro b hb
  have hb' : b ∈ l.mergeSort le := by simpa using hb
  rw [h] at hb'
  simp only [List.mem_cons] at hb'
  rcases hb' with rfl | hbt
  · simpa using total b b
  · exact hhead b hbt

theorem min?_some_le_of_mem {l : List Nat} {s : Nat} (hs : s ∈ l) :
    ∃ t, l.min? = some t ∧ t ≤ s := by
  cases l with
  | nil => simp at hs
  | cons x xs =>
      let t := xs.min?.elim x (min x)
      have hmin : (x :: xs).min? = some t := by
        simp [t]
      exact ⟨t, hmin, (List.min?_eq_some_iff.mp hmin).2 s hs⟩

def dpStep (edge : Nat → Nat → Nat) (n : Nat)
    (suffix : Array Nat) (done : Nat) : Array Nat :=
  suffix.push (((List.range (done + 1)).map (fun d =>
    edge (n - done - 1) (n - done - 1 + d + 1) +
      suffix[done - d]?.getD 0)).min?.getD 0)

def seg (n off : Nat) (edge : Nat → Nat → Nat) : Nat :=
  match n with
  | 0 => 0
  | m + 1 =>
      ((List.range (m + 1)).map (fun d =>
        edge off (off + d + 1) + seg (m - d) (off + d + 1) edge)).min?.getD 0

def suffixAt (edge : Nat → Nat → Nat) (n : Nat) : Nat → Array Nat
  | 0 => #[0]
  | done + 1 => dpStep edge n (suffixAt edge n done) done

def minCost (f : Writer) (fee price : Nat) (xs : List Nat) : Nat :=
  ((parts xs).map (objective f fee price)).min?.getD 0

theorem foldl_range_suffixAt (edge : Nat → Nat → Nat) (n done : Nat) :
    (List.range done).foldl (dpStep edge n) #[0] = suffixAt edge n done := by
  induction done with
  | zero => rfl
  | succ done ih =>
      rw [List.range_succ, List.foldl_append, ih]
      simp [suffixAt]

theorem objective_cons (f : Writer) (fee price : Nat) (xs : List Nat)
    (k : Nat) (tail : List (List Nat)) (hk : k ≤ xs.length) :
    objective f fee price (xs.take k :: tail) =
      fee + chosen f (xs.take k) + price * k ^ 2 + objective f fee price tail := by
  unfold objective charge seekWork
  simp only [List.map_cons, List.sum_cons, List.length_take, Nat.min_eq_left hk,
    Nat.mul_add]
  omega

theorem pageLimit_le_of_cover (n cap k : Nat) (hcap : 0 < cap)
    (hk : n ≤ k * cap) : pageLimit n cap ≤ k := by
  unfold pageLimit
  rw [Nat.div_le_iff_le_mul_add_pred hcap]
  rw [Nat.mul_comm cap k]
  omega

theorem parts_append (a b : List Nat) (pa pb : List (List Nat))
    (ha : pa ∈ parts a) (hb : pb ∈ parts b) : pa ++ pb ∈ parts (a ++ b) := by
  induction a generalizing pa with
  | nil =>
      simp [parts] at ha
      subst pa
      simpa using hb
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at ha
      rcases ha with ⟨ps', hps', hmem⟩
      have hrec : ps' ++ pb ∈ parts (xs ++ b) := ih ps' hps'
      simp only [List.cons_append, parts, List.mem_flatMap]
      refine ⟨ps' ++ pb, hrec, ?_⟩
      match ps', hmem with
      | [], hmem =>
          simp at hmem
          subst hmem
          cases pb <;> simp
      | a1 :: rest, hmem =>
          simp only [List.mem_cons, List.not_mem_nil, or_false] at hmem
          rcases hmem with rfl | rfl <;> cases pb <;> simp_all

theorem parts_flatten (xs : List Nat) (ps : List (List Nat))
    (h : ps ∈ parts xs) : ps.flatten = xs := by
  induction xs generalizing ps with
  | nil =>
      simp [parts] at h
      simp [h]
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at h
      rcases h with ⟨ps', hps', hmem⟩
      have hflat := ih ps' hps'
      cases ps' with
      | nil =>
          dsimp only at hmem
          have hsing : ps = [[x]] := by simpa using hmem
          subst ps
          simp [hflat]
      | cons a rest =>
          dsimp only at hmem
          have hcases : ps = [x] :: a :: rest ∨ ps = (x :: a) :: rest := by
            simpa only [List.mem_cons, List.not_mem_nil, or_false] using hmem
          rcases hcases with rfl | rfl <;>
            simpa [List.flatten_cons] using congrArg (List.cons x) hflat

theorem parts_decompose (xs : List Nat) (hxs : xs ≠ []) (ps : List (List Nat))
    (h : ps ∈ parts xs) :
    ∃ k, 0 < k ∧ k ≤ xs.length ∧ ∃ tail,
      ps = xs.take k :: tail ∧ tail ∈ parts (xs.drop k) := by
  induction xs generalizing ps with
  | nil => exact (hxs rfl).elim
  | cons x xs ih =>
      simp only [parts, List.mem_flatMap] at h
      rcases h with ⟨ps', hps', hmem⟩
      cases ps' with
      | nil =>
          have hxsnil : xs = [] := by simpa using parts_flatten xs [] hps'
          subst xs
          dsimp only at hmem
          have hsing : ps = [[x]] := by simpa using hmem
          subst ps
          exact ⟨1, by decide, by simp, [], by simp,
            by change ([] : List (List Nat)) ∈ [[]]; simp⟩
      | cons a rest =>
          have hxsne : xs ≠ [] := by
            intro hnil
            subst xs
            simp [parts] at hps'
          have hcases : ps = [x] :: a :: rest ∨ ps = (x :: a) :: rest := by
            simpa only [List.mem_cons, List.not_mem_nil, or_false] using hmem
          rcases hcases with rfl | rfl
          · exact ⟨1, by decide, by simp, a :: rest, by simp, hps'⟩
          · obtain ⟨k, hk, hklen, tail, hps, htail⟩ := ih hxsne (a :: rest) hps'
            have hcons : a :: rest = xs.take k :: tail := hps
            have ha : a = xs.take k := (List.cons.inj hcons).1
            have hrt : rest = tail := (List.cons.inj hcons).2
            subst a
            subst tail
            refine ⟨k + 1, by omega, by simp only [List.length_cons]; omega,
              rest, ?_, htail⟩
            simp [List.take_succ_cons, List.drop_succ_cons]

theorem parts_length_sum (xs : List Nat) (ps : List (List Nat))
    (h : ps ∈ parts xs) : (ps.map List.length).sum = xs.length := by
  have hf := parts_flatten xs ps h
  have := congrArg List.length hf
  simpa [List.length_flatten] using this

theorem parts_ne_nil (xs : List Nat) : parts xs ≠ [] := by
  induction xs with
  | nil => simp [parts]
  | cons x xs ih =>
      intro h
      have hall := List.flatMap_eq_nil_iff.mp h
      cases hp : parts xs with
      | nil => exact ih hp
      | cons ps rest =>
          have hps := hall ps (by simp [hp])
          cases ps with
          | nil => simp at hps
          | cons a rest => simp at hps

theorem parts_prepend (xs : List Nat) (k : Nat) (tail : List (List Nat))
    (hk : 0 < k) (hklen : k ≤ xs.length) (htail : tail ∈ parts (xs.drop k)) :
    xs.take k :: tail ∈ parts xs := by
  induction k generalizing xs with
  | zero => omega
  | succ k ih =>
      cases xs with
      | nil => simp at hklen
      | cons x xs =>
          simp only [List.length_cons] at hklen
          cases k with
          | zero =>
              cases tail with
              | nil =>
                  have hnil : xs = [] := by simpa using parts_flatten xs [] htail
                  subst xs
                  simp [parts]
              | cons a rest =>
                  rw [parts]
                  exact List.mem_flatMap.mpr ⟨a :: rest, htail, by simp⟩
          | succ k' =>
              rw [List.take_succ_cons]
              rw [List.drop_succ_cons] at htail
              rw [parts]
              exact List.mem_flatMap.mpr ⟨xs.take (k' + 1) :: tail,
                ih xs (by omega) (by omega) htail, by simp⟩

theorem parts_sum_length (xs : List Nat) : ∀ ps, ps ∈ parts xs → xs.length = (ps.map List.length).sum := by
  induction xs with
  | nil =>
      intro ps h
      simp [parts] at h
      subst ps
      simp
  | cons x xs ih =>
      intro ps h
      simp only [parts, List.mem_flatMap] at h
      rcases h with ⟨qs, hqs, hmem⟩
      have hsum := ih qs hqs
      cases qs with
      | nil =>
          simp at hmem
          subst ps
          simp [hsum]
      | cons a rest =>
          simp at hmem
          rcases hmem with hps | hps
          · subst ps
            simp [hsum] <;> omega
          · subst ps
            simp [hsum] <;> omega

theorem plan_mem_parts (f : Writer) (fee price : Nat) (xs : List Nat) :
    plan f fee price xs ∈ parts xs := by
  let le := fun a b => decide (objective f fee price a ≤ objective f fee price b)
  change ((parts xs).mergeSort le).head?.getD [] ∈ parts xs
  cases hm : (parts xs).mergeSort le with
  | nil =>
      have hlen := List.length_mergeSort (parts xs) (le := le)
      rw [hm] at hlen
      exact (parts_ne_nil xs (List.length_eq_zero_iff.mp hlen.symm)).elim
  | cons a t =>
      change a ∈ parts xs
      have hmem : a ∈ (parts xs).mergeSort le := by
        rw [hm]
        exact List.mem_cons_self
      exact List.mem_mergeSort.mp hmem

theorem plan_min (f : Writer) (fee price : Nat) (xs : List Nat) (ps : List (List Nat))
    (hps : ps ∈ parts xs) :
    objective f fee price (plan f fee price xs) ≤ objective f fee price ps := by
  let le := fun a b => decide (objective f fee price a ≤ objective f fee price b)
  have htrans : ∀ a b c : List (List Nat), le a b = true → le b c = true → le a c = true := by
    intro a b c hab hbc
    exact decide_eq_true (Nat.le_trans (of_decide_eq_true hab) (of_decide_eq_true hbc))
  have htotal : ∀ a b : List (List Nat), (le a b || le b a) = true := by
    intro a b
    by_cases h : objective f fee price a ≤ objective f fee price b
    · simp [le, h]
    · have h' : objective f fee price b ≤ objective f fee price a := Nat.le_of_not_ge h
      simp [le, h, h']
  have hne : (parts xs).mergeSort le ≠ [] := by
    intro hm
    have hlen := List.length_mergeSort (parts xs) (le := le)
    rw [hm] at hlen
    exact parts_ne_nil xs (List.length_eq_zero_iff.mp hlen.symm)
  cases hm : (parts xs).mergeSort le with
  | nil => exact (hne hm).elim
  | cons a t =>
      have hle := mergeSort_head_min le htrans htotal hm ps hps
      have hnat : objective f fee price a ≤ objective f fee price ps :=
        of_decide_eq_true hle
      change objective f fee price (((parts xs).mergeSort le).head?.getD []) ≤
        objective f fee price ps
      rw [hm]
      exact hnat

theorem hotPointReads_holds (f : Writer) : hotPointReads f := by
  intro xs fee p q hpq
  let A := plan f fee p xs
  let B := plan f fee q xs
  have hA : objective f fee p A ≤ objective f fee p B :=
    plan_min f fee p xs B (plan_mem_parts f fee q xs)
  have hB : objective f fee q B ≤ objective f fee q A :=
    plan_min f fee q xs A (plan_mem_parts f fee p xs)
  change seekWork B ≤ seekWork A
  apply Nat.le_of_not_gt
  intro hnot
  have hBA : seekWork A < seekWork B := by omega
  have hq : q = p + (q - p) := by omega
  have hpos : 0 < q - p := by omega
  have hr : (q - p) * seekWork A < (q - p) * seekWork B :=
    Nat.mul_lt_mul_of_pos_left hBA hpos
  have hqB : q * seekWork B = p * seekWork B + (q - p) * seekWork B := by
    have heq : q * seekWork B = (p + (q - p)) * seekWork B :=
      congrArg (fun z => z * seekWork B) hq
    rw [Nat.add_mul] at heq
    exact heq
  have hqA : q * seekWork A = p * seekWork A + (q - p) * seekWork A := by
    have heq : q * seekWork A = (p + (q - p)) * seekWork A :=
      congrArg (fun z => z * seekWork A) hq
    rw [Nat.add_mul] at heq
    exact heq
  simp only [objective] at hA hB
  omega

theorem runs_replicate_succ (v : Nat) (n : Nat) :
    runs (List.replicate (n + 1) v) = [(v, n + 1)] := by
  induction n with
  | zero => simp [runs, List.replicate]
  | succ n ih =>
      change runs (v :: List.replicate (n + 1) v) = [(v, Nat.succ n + 1)]
      unfold runs
      rw [ih]
      simp

theorem seg_shift (edge : Nat → Nat → Nat) (n off : Nat) :
    seg n off edge = seg n 0 (fun a b => edge (off + a) (off + b)) := by
  revert edge off
  induction n using Nat.strongRecOn with
  | ind n ih =>
    intro edge off
    cases n with
    | zero => simp [seg]
    | succ m =>
      simp only [seg]
      apply congrArg (fun l : List Nat => l.min?.getD 0)
      apply List.map_congr_left
      intro d hd
      have hd' : d ≤ m := by
        have hmem := hd
        simp [List.mem_range] at hmem
        omega
      rw [ih (m - d) (by omega) edge (off + d + 1)]
      simp only [Nat.zero_add]
      rw [ih (m - d) (by omega) (fun a b => edge (off + a) (off + b)) (d + 1)]
      rw [show off + d + 1 = off + (d + 1) by omega]
      congr 1
      apply congrArg (fun e => seg (m - d) 0 e)
      funext a b
      congr 1 <;> omega

theorem seg_interval_drop (f : Writer) (fee price : Nat) (xs : List Nat)
    (n k : Nat) :
    seg n k (intervalEdge f fee price xs) =
      seg n 0 (intervalEdge f fee price (xs.drop k)) := by
  rw [seg_shift, intervalEdge_shift]

theorem suffixAt_size (edge : Nat → Nat → Nat) (n done : Nat) :
    (suffixAt edge n done).size = done + 1 := by
  induction done with
  | zero => rfl
  | succ done ih => simp [suffixAt, dpStep, Array.size_push, ih]

theorem suffixAt_get (edge : Nat → Nat → Nat) (n done : Nat) (hdone : done ≤ n) :
    ∀ j, j ≤ done → (suffixAt edge n done)[j]? = some (seg j (n - j) edge) := by
  induction done with
  | zero =>
      intro j hj
      have : j = 0 := by omega
      subst j
      simp [suffixAt, seg]
  | succ done ih =>
      intro j hj
      rw [suffixAt, dpStep, Array.getElem?_push, suffixAt_size]
      by_cases hjeq : j = done + 1
      · subst j
        rw [if_pos rfl]
        have hopt :
            ((List.range (done + 1)).map (fun d =>
              edge (n - done - 1) (n - done - 1 + d + 1) +
                (suffixAt edge n done)[done - d]?.getD 0)) =
            ((List.range (done + 1)).map (fun d =>
              edge (n - done - 1) (n - done - 1 + d + 1) +
                seg (done - d) (n - done - 1 + d + 1) edge)) := by
          apply List.map_congr_left
          intro d hd
          have hd' : d ≤ done := by
            have hmem := hd
            simp [List.mem_range] at hmem
            omega
          rw [ih (by omega) (done - d) (by omega)]
          have harg : n - (done - d) = n - done - 1 + d + 1 := by omega
          rw [harg]
          simp
        apply congrArg some
        change (((List.range (done + 1)).map (fun d =>
          edge (n - done - 1) (n - done - 1 + d + 1) +
            (suffixAt edge n done)[done - d]?.getD 0)).min?.getD 0) = _
        rw [hopt, show n - (done + 1) = n - done - 1 by omega]
        simp [seg]
      · rw [if_neg hjeq]
        exact ih (by omega) j (by omega)

theorem uleb_len_pos (n : Nat) : 0 < (uleb n).length := by
  unfold uleb
  split <;> simp

theorem frame_len_ge_two (f : Writer) (xs : List Nat) :
    2 ≤ (frame f xs).length := by
  simp [frame]
  have h := uleb_len_pos xs.length
  omega

theorem raw_len_ge_two (xs : List Nat) : 2 ≤ (raw xs).length := by
  simp [raw]
  have h := uleb_len_pos xs.length
  omega

theorem uleb_len_succ (n : Nat) (h : ¬ n < 128) :
    (uleb n).length = 1 + (uleb (n / 128)).length := by
  rw [uleb]
  simp [h]
  omega

theorem uleb_len_le_one (n : Nat) : (uleb n).length ≤ 1 ↔ n < 128 := by
  by_cases hn : n < 128
  · have h1 : uleb n = [n] := by rw [uleb]; simp [hn]
    rw [h1]
    simp [hn]
  · have hlen : 2 ≤ (uleb n).length := by
      rw [uleb_len_succ n hn]
      have := uleb_len_pos (n / 128)
      omega
    constructor
    · intro h; omega
    · intro h; omega

theorem uleb_len_le_succ (n k : Nat) :
    (uleb n).length ≤ k + 1 ↔ n < 128 ^ (k + 1) := by
  induction k generalizing n with
  | zero =>
      simpa using uleb_len_le_one n
  | succ k ih =>
      by_cases hn : n < 128
      · have h1 : uleb n = [n] := by rw [uleb]; simp [hn]
        have hlen1 : (uleb n).length = 1 := by rw [h1]; simp
        constructor
        · intro _
          calc n < 128 := hn
            _ ≤ 128 ^ (k + 1 + 1) := by
              have hk1 : 1 ≤ k + 1 + 1 := by omega
              simpa using Nat.pow_le_pow_right (by decide : 0 < 128) hk1
        · intro _
          rw [hlen1]
          omega
      · rw [uleb_len_succ n hn]
        have hih := ih (n / 128)
        constructor
        · intro h
          have hd : (uleb (n / 128)).length ≤ k + 1 := by omega
          have hdiv : n / 128 < 128 ^ (k + 1) := hih.mp hd
          rw [Nat.div_lt_iff_lt_mul (by decide : 0 < 128)] at hdiv
          calc n < 128 ^ (k + 1) * 128 := hdiv
            _ = 128 ^ (k + 1 + 1) := (Nat.pow_succ 128 (k + 1)).symm
        · intro h
          have hdiv : n / 128 < 128 ^ (k + 1) := by
            rw [Nat.div_lt_iff_lt_mul (by decide : 0 < 128)]
            calc n < 128 ^ (k + 1 + 1) := h
              _ = 128 ^ (k + 1) * 128 := by rw [Nat.pow_succ]
          have hd := hih.mpr hdiv
          omega

theorem width_eq (n : Nat) (hn : n ≠ 0) : width n = n.log2 + 1 := by
  unfold width
  simp [hn]

theorem lt_two_pow_width (n : Nat) : n < 2 ^ width n := by
  by_cases hn : n = 0
  · subst hn
    simp [width]
  · rw [width_eq n hn]
    exact Nat.lt_log2_self

theorem width_le_iff (n W : Nat) (hn : n ≠ 0) : width n ≤ W ↔ n < 2 ^ W := by
  rw [width_eq n hn]
  constructor
  · intro h
    exact (Nat.log2_lt hn).mp (by omega)
  · intro h
    have hh := (Nat.log2_lt hn).mpr h
    omega

theorem ubytes_le_iff (n k : Nat) (hk : 0 < k) : ubytes n ≤ k ↔ n < 128 ^ k := by
  unfold ubytes
  constructor
  · intro h
    have hw7 : (width n + 6) / 7 ≤ k := (Nat.max_le.mp h).2
    have hw : width n ≤ 7 * k := by
      have hh := (Nat.div_le_iff_le_mul_add_pred (by decide : 0 < 7)).mp hw7
      omega
    calc n < 2 ^ width n := lt_two_pow_width n
      _ ≤ 2 ^ (7 * k) := Nat.pow_le_pow_right (by decide : 0 < 2) hw
      _ = 128 ^ k := by
        have h128 : (128 : Nat) = 2 ^ 7 := by decide
        rw [h128, ← Nat.pow_mul]
  · intro h
    apply Nat.max_le.mpr
    constructor
    · omega
    · have hw : width n ≤ 7 * k := by
        by_cases hn : n = 0
        · subst hn
          simp [width]
        · have hlt : n < 2 ^ (7 * k) := by
            have h128 : (128 : Nat) = 2 ^ 7 := by decide
            rw [h128, ← Nat.pow_mul] at h
            exact h
          exact (width_le_iff n (7 * k) hn).mpr hlt
      rw [Nat.div_le_iff_le_mul_add_pred (by decide : 0 < 7)]
      omega

theorem uleb_length_pos (n : Nat) : 0 < (uleb n).length := by
  unfold uleb
  split <;> simp

theorem uleb_pos (n : Nat) : 0 < (uleb n).length := by
  unfold uleb
  split <;> simp

theorem width_mono {a b : Nat} (hab : a ≤ b) : width a ≤ width b := by
  by_cases ha : a = 0
  · subst a
    simp [width]
  · have hlt : a < 2 ^ width b := Nat.lt_of_le_of_lt hab (lt_two_pow_width b)
    exact (width_le_iff a (width b) ha).mpr hlt

theorem eraseDups_replicate_succ (x : Nat) (n : Nat) :
    (List.replicate (n + 1) x).eraseDups = [x] := by
  induction n with
  | zero => simp [List.eraseDups_cons]
  | succ n ih => simp [List.replicate, List.eraseDups_cons]

theorem ubytes_mono {a b : Nat} (hab : a ≤ b) : ubytes a ≤ ubytes b := by
  unfold ubytes
  apply Nat.max_le.mpr
  constructor
  · exact Nat.le_max_left 1 ((width b + 6) / 7)
  · exact Nat.le_trans (Nat.div_le_div_right (Nat.add_le_add_right (width_mono hab) 6))
      (Nat.le_max_right 1 ((width b + 6) / 7))

theorem uleb_len_le_iff (n k : Nat) (hk : 0 < k) :
    (uleb n).length ≤ k ↔ n < 128 ^ k := by
  obtain ⟨j, rfl⟩ := Nat.exists_eq_succ_of_ne_zero (Nat.ne_of_gt hk)
  exact uleb_len_le_succ n j

theorem minSpec : ∀ (l : List Nat),
    (l.min? = none ↔ l = []) ∧
    (∀ m, l.min? = some m → m ∈ l ∧ ∀ x ∈ l, m ≤ x) := by
  intro l
  induction l with
  | nil => simp [List.min?]
  | cons x xs ih =>
      constructor
      · constructor
        · intro h
          cases hxs : xs.min? with
          | none =>
              rw [List.min?_cons] at h
              simp [hxs] at h
          | some y =>
              rw [List.min?_cons] at h
              simp [hxs] at h
        · intro h
          simp at h
      · intro m hm
        cases hxs : xs.min? with
        | none =>
            rw [List.min?_cons] at hm
            simp [hxs] at hm
            subst m
            have hxsempty : xs = [] := ih.1.mp hxs
            subst xs
            simp
        | some y =>
            rw [List.min?_cons] at hm
            simp [hxs] at hm
            subst m
            have hymem : y ∈ xs := (ih.2 y hxs).1
            have hyle : ∀ z ∈ xs, y ≤ z := (ih.2 y hxs).2
            by_cases hxy : x ≤ y
            · rw [Nat.min_eq_left hxy]
              constructor
              · simp
              · intro z hz
                simp only [List.mem_cons] at hz
                rcases hz with rfl | hz
                · omega
                · exact Nat.le_trans hxy (hyle z hz)
            · have hyx : y ≤ x := by omega
              rw [Nat.min_eq_right hyx]
              constructor
              · exact List.mem_cons_of_mem x hymem
              · intro z hz
                simp only [List.mem_cons] at hz
                rcases hz with rfl | hz
                · exact hyx
                · exact hyle z hz

theorem uleb_len_le_ubytes (n : Nat) : (uleb n).length ≤ ubytes n := by
  have hubpos : 0 < ubytes n := by unfold ubytes; omega
  obtain ⟨j, hj⟩ := Nat.exists_eq_succ_of_ne_zero (Nat.ne_of_gt hubpos)
  rw [hj]
  exact (uleb_len_le_succ n j).mpr ((ubytes_le_iff n (j + 1) (by omega)).mp (by omega))

theorem chosen_ge_two (f : Writer) (xs : List Nat) : 2 ≤ chosen f xs := by
  exact Nat.le_min.mpr ⟨frame_len_ge_two f xs, raw_len_ge_two xs⟩

theorem charge_ge_mul (f : Writer) (fee : Nat) (ps : List (List Nat)) :
    (fee + 2) * ps.length ≤ charge f fee ps := by
  unfold charge
  induction ps with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      have hp : 2 ≤ chosen f p := chosen_ge_two f p
      have hmul : (fee + 2) * (ps.length + 1) =
          (fee + 2) * ps.length + (fee + 2) := by
        rw [Nat.mul_add, Nat.mul_one]
      omega

theorem mod_succ_of_lt (n cap : Nat) (hcap : 0 < cap) (hnpos : 0 < n)
    (h : (n - 1) % cap + 1 < cap) : n % cap = (n - 1) % cap + 1 := by
  have hn : n - 1 + 1 = n := Nat.sub_add_cancel (by omega)
  have hc1 : 1 < cap := by omega
  calc
    n % cap = ((n - 1) + 1) % cap := by rw [hn]
    _ = ((n - 1) % cap + 1 % cap) % cap := Nat.add_mod _ _ _
    _ = ((n - 1) % cap + 1) % cap := by rw [Nat.mod_eq_of_lt hc1]
    _ = (n - 1) % cap + 1 := Nat.mod_eq_of_lt h

theorem mod_zero_of_pred (n cap : Nat) (hcap : 0 < cap) (hn : 0 < n)
    (h : (n - 1) % cap + 1 = cap) : n % cap = 0 := by
  by_cases hc1 : cap = 1
  · subst cap
    exact Nat.mod_one n
  · have hc1' : 1 < cap := by omega
    have hn' : n - 1 + 1 = n := Nat.sub_add_cancel (by omega)
    have hp : (n - 1) % cap = cap - 1 := by omega
    calc
      n % cap = ((n - 1) + 1) % cap := by rw [hn']
      _ = ((n - 1) % cap + 1 % cap) % cap := Nat.add_mod _ _ _
      _ = ((cap - 1) + 1) % cap := by rw [hp, Nat.mod_eq_of_lt hc1']
      _ = cap % cap := by rw [Nat.sub_add_cancel (by omega)]
      _ = 0 := Nat.mod_self cap

theorem pageLimit_zero (cap : Nat) (hcap : 0 < cap) : pageLimit 0 cap = 0 := by
  unfold pageLimit
  rw [Nat.div_eq_of_lt]
  omega

theorem map_ne_nil {α β : Type} (g : α → β) (l : List α) (h : l ≠ []) :
    l.map g ≠ [] := by
  cases l with
  | nil => contradiction
  | cons a t => simp

theorem pageLimit_succ_chunk (n cap : Nat) (hcap : 0 < cap) (hgt : cap < n) :
    pageLimit n cap = 1 + pageLimit (n - cap) cap := by
  unfold pageLimit
  have hsub : n - cap + cap - 1 = n - 1 := by omega
  rw [hsub]
  have hn1 : n + cap - 1 = (n - 1) + cap := by omega
  rw [hn1]
  have hdiv := Nat.add_mul_div_right (n - 1) 1 hcap
  simpa [Nat.add_comm, Nat.add_left_comm, Nat.add_assoc, Nat.one_mul] using hdiv

theorem pageLimit_succ_of_mod (n cap : Nat) (hcap : 0 < cap) (hmod : n % cap = 0) :
    pageLimit (n + 1) cap = pageLimit n cap + 1 := by
  have hdiv : cap * (n / cap) = n := by
    have h := Nat.div_add_mod n cap
    omega
  have hdiv' : (n / cap) * cap = n := by rw [Nat.mul_comm, hdiv]
  have h1 : (n + cap - 1) / cap = n / cap := by
    apply Nat.div_eq_of_lt_le
    · omega
    · rw [Nat.succ_mul, hdiv']
      omega
  have h2 : (n + 1 + cap - 1) / cap = n / cap + 1 := by
    apply Nat.div_eq_of_lt_le
    · rw [Nat.succ_mul, hdiv']
      omega
    · rw [Nat.succ_mul, Nat.succ_mul, hdiv']
      omega
  unfold pageLimit
  rw [h1, h2]

theorem bc_loop (n : Nat) (edge : Nat → Nat → Nat) (done r : Nat)
    (suffix : Array Nat) (hsum : done + r = n) :
    forIn (List.range' done r) suffix (bcBody n edge) =
      pure (bcRun n edge done r suffix) := by
  induction r generalizing done suffix with
  | zero => simp [bcRun]
  | succ r ih =>
      simp only [List.range'_succ, List.forIn_cons, bcBody]
      change forIn (List.range' (done + 1) r) (bcStep n edge done suffix)
        (bcBody n edge) = pure (bcRun n edge done (r + 1) suffix)
      simpa [bcRun] using ih (done + 1) (bcStep n edge done suffix) (by omega)

theorem exists_good (cap : Nat) (hcap : 0 < cap) :
    ∀ xs, ∃ ps ∈ parts xs,
      (∀ p ∈ ps, p.length ≤ cap) ∧
      ps.length ≤ pageLimit xs.length cap ∧
      (xs ≠ [] → (ps.head?.getD []).length = (xs.length - 1) % cap + 1) := by
  intro xs
  induction xs with
  | nil =>
      refine ⟨[], ?_, ?_, ?_, ?_⟩
      · simp [parts]
      · simp
      · simp [pageLimit]
      · intro h
        contradiction
  | cons x xs ih =>
      by_cases hxs : xs = []
      · subst xs
        refine ⟨[[x]], ?_, ?_, ?_, ?_⟩
        · simp [parts]
        · intro p hp
          simp only [List.mem_singleton] at hp
          subst p
          exact hcap
        · simp [pageLimit, Nat.div_self hcap]
        · intro _
          simp
      · rcases ih with ⟨ps, hpsmem, hpsle, hpscnt, hpshead⟩
        have hhead := hpshead hxs
        cases ps with
        | nil =>
            have hsum := parts_sum_length xs [] hpsmem
            have hsum0 : xs.length = 0 := by simpa using hsum
            have hxn : 0 < xs.length := List.length_pos_iff.mpr hxs
            exfalso
            omega
        | cons a rest =>
            simp only [List.length_cons] at hpscnt
            have hxn : 0 < xs.length := List.length_pos_iff.mpr hxs
            have hflen : a.length = (xs.length - 1) % cap + 1 := by simpa using hhead
            by_cases hfull : a.length = cap
            · have hmod : xs.length % cap = 0 :=
                mod_zero_of_pred xs.length cap hcap hxn (by omega)
              have hstep := pageLimit_succ_of_mod xs.length cap hcap hmod
              refine ⟨[x] :: a :: rest, ?_, ?_, ?_, ?_⟩
              · simp only [parts, List.mem_flatMap]
                refine ⟨a :: rest, hpsmem, ?_⟩
                simp
              · intro p hp
                simp only [List.mem_cons] at hp
                rcases hp with rfl | hp
                · exact hcap
                · exact hpsle p (by simp [hp])
              · simp only [List.length_cons]
                omega
              · intro _
                simp [hmod]
            · have hale : a.length ≤ cap := hpsle a (by simp)
              have hlt : a.length < cap := by omega
              refine ⟨(x :: a) :: rest, ?_, ?_, ?_, ?_⟩
              · simp only [parts, List.mem_flatMap]
                refine ⟨a :: rest, hpsmem, ?_⟩
                simp
              · intro p hp
                simp only [List.mem_cons] at hp
                rcases hp with rfl | hp
                · simp only [List.length_cons]
                  omega
                · exact hpsle p (by simp [hp])
              · simp only [List.length_cons]
                have hmono : pageLimit xs.length cap ≤ pageLimit (xs.length + 1) cap := by
                  unfold pageLimit
                  exact Nat.div_le_div_right (by omega)
                omega
              · intro _
                simp
                have hmod := mod_succ_of_lt xs.length cap hcap hxn (by omega)
                omega

theorem seg_lower (f : Writer) (fee price : Nat) :
    ∀ n, ∀ xs : List Nat, xs.length = n →
      ∀ ps ∈ parts xs,
        seg n 0 (intervalEdge f fee price xs) ≤ objective f fee price ps := by
  intro n
  induction n using Nat.strongRecOn with
  | ind n ih =>
      intro xs hlen ps hps
      cases n with
      | zero =>
          have hnil : xs = [] := by
            apply List.length_eq_zero_iff.mp
            simpa using hlen
          subst xs
          simp [parts] at hps
          subst ps
          simp [seg, objective]
      | succ m =>
          cases xs with
          | nil => simp at hlen
          | cons x xs' =>
              obtain ⟨k, hkpos, hklen, tail, hrfl, htail⟩ :=
                parts_decompose (x :: xs') (by simp) ps hps
              subst ps
              let ys : List Nat := (x :: xs').drop k
              have hyslen : ys.length = m + 1 - k := by
                dsimp [ys]
                rw [List.length_drop, hlen]
              have hlt : m + 1 - k < m + 1 := by omega
              have ihys : seg (m + 1 - k) 0 (intervalEdge f fee price ys) ≤
                  objective f fee price tail := ih (m + 1 - k) hlt ys hyslen tail htail
              let edge := intervalEdge f fee price (x :: xs')
              have hkmem : k - 1 ∈ List.range (m + 1) := by
                simp [List.mem_range]
                omega
              have hoptmem : edge 0 ((k - 1) + 1) + seg (m - (k - 1)) ((k - 1) + 1) edge ∈
                  (List.range (m + 1)).map (fun d =>
                    edge 0 (d + 1) + seg (m - d) (d + 1) edge) := by
                exact List.mem_map.mpr ⟨k - 1, hkmem, rfl⟩
              have hunfold : seg (m + 1) 0 edge =
                  ((List.range (m + 1)).map (fun d =>
                    edge 0 (d + 1) + seg (m - d) (d + 1) edge)).min?.getD 0 := by
                simp [seg]
              have hsegle : seg (m + 1) 0 edge ≤
                  edge 0 ((k - 1) + 1) + seg (m - (k - 1)) ((k - 1) + 1) edge := by
                rw [hunfold]
                exact min?_getD_le_mem_nat _ _ hoptmem
              have heqk : (k - 1) + 1 = k := by omega
              have hrest : m - (k - 1) = m + 1 - k := by omega
              have hsegle' : seg (m + 1) 0 edge ≤ edge 0 k + seg (m + 1 - k) k edge := by
                rw [heqk, hrest] at hsegle
                exact hsegle
              have hsegdrop : seg (m + 1 - k) k edge =
                  seg (m + 1 - k) 0 (intervalEdge f fee price ys) := by
                dsimp [edge, ys]
                exact seg_interval_drop f fee price (x :: xs') (m + 1 - k) k
              have hedge0 : edge 0 k =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 := by
                simp [edge, intervalEdge]
              have hobj : objective f fee price ((x :: xs').take k :: tail) =
                  fee + chosen f ((x :: xs').take k) + price * k ^ 2 +
                    objective f fee price tail :=
                objective_cons f fee price (x :: xs') k tail hklen
              change seg (m + 1) 0 edge ≤ objective f fee price ((x :: xs').take k :: tail)
              rw [hsegdrop, hedge0] at hsegle'
              rw [hobj]
              omega

theorem fixed_len (p : List Nat) : (fixed p).length = 4 * p.length := by
  induction p with
  | nil => simp [fixed]
  | cons x xs ih =>
      rw [show fixed (x::xs) = little x 4 ++ fixed xs by rfl]
      simp [little_len, ih, Nat.succ_mul]
      omega

theorem chosen_le_raw (f : List Nat → Bytes) (p : List Nat) :
    chosen f p ≤ 1 + (uleb p.length).length + 4 * p.length := by
  unfold chosen
  apply Nat.le_trans (Nat.min_le_right _ _)
  simp [raw, fixed_len]
  omega

theorem intervalEdge_zero (f : Writer) (fee price : Nat) (ys : List Nat) (k : Nat) :
    intervalEdge f fee price ys 0 k = fee + chosen f (ys.take k) + price * k ^ 2 := by
  simp [intervalEdge]

theorem objective_singleton (f : Writer) (fee price : Nat) (p : List Nat) :
    objective f fee price [p] = fee + chosen f p + price * p.length ^ 2 := by
  simp [objective, charge, seekWork]

theorem seg_succ (m off : Nat) (edge : Nat → Nat → Nat) :
    seg (m + 1) off edge =
      ((List.range (m + 1)).map (fun d =>
        edge off (off + d + 1) + seg (m - d) (off + d + 1) edge)).min?.getD 0 := by
  simp [seg]

theorem blockCost_segCost_of_flatten (f : Writer) (fee price : Nat)
    (xs : List Nat) (start : Nat) (ps : List (List Nat))
    (hflat : ps.flatten = xs.drop start) :
    blockCost (segCost f fee price xs) start ps =
      (ps.map (fun p => fee + chosen f p + price * p.length ^ 2)).sum := by
  induction ps generalizing start xs with
  | nil => simp [blockCost]
  | cons p rest ih =>
      have hfl : p ++ rest.flatten = xs.drop start := by simpa using hflat
      have hptake : (xs.drop start).take p.length = p := by
        rw [← hfl]
        simp
      have hdrop1 : (xs.drop start).drop p.length = rest.flatten := by
        rw [← hfl]
        simp
      have hdrop : xs.drop (start + p.length) = rest.flatten := by
        simpa [List.drop_drop] using hdrop1
      simp only [blockCost, segCost, hptake, Nat.add_sub_cancel_left]
      rw [ih (start := start + p.length) (xs := xs) hdrop.symm]
      simp

theorem minObj_le (f : Writer) (fee price : Nat) (xs : List Nat) (ps : List (List Nat))
    (hps : ps ∈ parts xs) : ((parts xs).map (obj f fee price)).min?.getD 0 ≤ obj f fee price ps := by
  exact min?_getD_le_mem_nat _ _ (List.mem_map.mpr ⟨ps, hps, rfl⟩)

end TinylambOpt.ResearchProofs.StorageExecution.Common_FrameSelection
