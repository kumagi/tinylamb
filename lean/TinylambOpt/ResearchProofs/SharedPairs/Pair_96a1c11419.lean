import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

namespace V1
def pow (xs : List Nat) : List (List Nat) :=
  xs.foldr (fun a acc => acc.flatMap (fun ys => [ys, a :: ys])) [[]]

def Cut (xs : List Nat) (v i : Nat) : Prop :=
  (∀ j, j < i → xs.getD j 0 < v) ∧
  (∀ j, i ≤ j → j < xs.length → v ≤ xs.getD j 0)

abbrev opt (a b : Nat) : Ranges :=
  TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b

abbrev inR (a b y : Nat) : Bool := a ≤ y && y < b

def step (acc : List Nat) (b : Nat) : List Nat :=
  acc ++ acc.map (fun z => z + 2 ^ b)

def GenInv (acc done rest : List Nat) : Prop :=
  (∀ z ∈ acc, ∀ i, z.testBit i = true → i ∈ done) ∧
  (∀ z, (∀ i, z.testBit i = true → i ∈ done) → z ∈ acc) ∧
  acc.Pairwise (· < ·) ∧
  done.Pairwise (· < ·) ∧
  (∀ d ∈ done, ∀ r ∈ rest, d < r) ∧
  rest.Pairwise (· < ·)

def SpansSpec (s : Search) : Prop :=
  ∀ u t x y, y < u → (member (s.spans u t x) y ↔ s.test t x y = true)

def SpansOrdered (s : Search) : Prop :=
  ∀ u t x, (s.spans u t x).Pairwise (fun p q => p.2 ≤ q.1) ∧
    ∀ p ∈ s.spans u t x, p.1 ≤ p.2

theorem arr_getD (xs : Array Nat) (i : Nat) : xs[i]?.getD 0 = xs.toList.getD i 0 := by
  by_cases h : i < xs.size
  · have h1 : xs[i]? = some xs[i] := Array.getElem?_eq_getElem h
    have h2 : i < xs.toList.length := by simpa using h
    have h3 : xs.toList[i]? = some xs.toList[i] := List.getElem?_eq_getElem h2
    simp only [h1, Option.getD_some]
    simp [List.getD, h3]
  · have hle : xs.size ≤ i := by omega
    have h1 : xs[i]? = none := Array.getElem?_eq_none hle
    have h2 : xs.toList.length ≤ i := by simpa using hle
    have h3 : xs.toList[i]? = none := List.getElem?_eq_none h2
    simp only [h1, Option.getD_none]
    simp [List.getD, h3]

theorem optional_eq (a b : Nat) : optional a b = if a < b then [(a, b)] else [] := rfl

theorem optional_none {a b : Nat} (h : ¬ a < b) :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b = [] := by
  simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]

theorem member_optional {a b y : Nat} :
    member (optional a b) y ↔ a ≤ y ∧ y < b := by
  by_cases h : a < b
  · simp [optional_eq, h, member]
  · simp [optional_eq, h, member]
    omega

theorem opt_eq (a b : Nat) : opt a b = if a < b then [(a, b)] else [] := rfl

theorem optional_some {a b : Nat} (h : a < b) :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b = [(a, b)] := by
  simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]

theorem member_opt_iff {a b y : Nat} :
    member (opt a b) y ↔ a ≤ y ∧ y < b := by
  by_cases h : a < b
  · rw [opt_eq, if_pos h]
    simp [member]
  · rw [opt_eq, if_neg h]
    simp [member]
    omega

theorem member_optional_iff {a b y : Nat} :
    member (TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b) y ↔ a ≤ y ∧ y < b := by
  by_cases h : a < b
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h, member]
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h, member]; omega


theorem member_append (r₁ r₂ : Ranges) (y : Nat) :
    member (r₁ ++ r₂) y = (member r₁ y || member r₂ y) := by
  simp [member, List.any_append]


theorem optional_ordered (a b : Nat) :
    (TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b).Pairwise (fun p q => p.2 ≤ q.1) ∧ ∀ p ∈ TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b, p.1 ≤ p.2 := by
  by_cases h : a < b
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h, Nat.le_of_lt h]
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]

theorem opt_ordered (a b : Nat) :
    (opt a b).Pairwise (fun p q => p.2 ≤ q.1) ∧ ∀ p ∈ opt a b, p.1 ≤ p.2 := by
  by_cases h : a < b
  · rw [opt_eq, if_pos h]
    simp [List.pairwise_cons, Nat.le_of_lt h]
  · rw [opt_eq, if_neg h]
    simp

theorem opt_append_ordered (a b c d u : Nat) (hbc : b ≤ c) :
    (opt a (min u b) ++ opt c (min u d)).Pairwise (fun p q => p.2 ≤ q.1) ∧
      ∀ p ∈ opt a (min u b) ++ opt c (min u d), p.1 ≤ p.2 := by
  have hminb : min u b ≤ c := Nat.le_trans (Nat.min_le_right u b) hbc
  refine ⟨?_, ?_⟩
  · by_cases h₁ : a < min u b <;> by_cases h₂ : c < min u d <;>
      rw [opt_eq, opt_eq] <;> simp [h₁, h₂, List.pairwise_cons] <;> omega
  · intro p hp
    simp only [List.mem_append] at hp
    rcases hp with hp | hp
    · by_cases h₁ : a < min u b
      · rw [opt_eq, if_pos h₁] at hp
        simp only [List.mem_singleton] at hp
        subst p
        simp_all
        omega
      · rw [opt_eq, if_neg h₁] at hp
        simp at hp
    · by_cases h₂ : c < min u d
      · rw [opt_eq, if_pos h₂] at hp
        simp only [List.mem_singleton] at hp
        subst p
        simp_all
        omega
      · rw [opt_eq, if_neg h₂] at hp
        simp at hp

theorem optional_append_ordered (a b c d u : Nat) (hbc : b ≤ c) :
    (optional a (min u b) ++ optional c (min u d)).Pairwise (fun p q => p.2 ≤ q.1) ∧
      ∀ p ∈ optional a (min u b) ++ optional c (min u d), p.1 ≤ p.2 := by
  constructor
  · by_cases h₁ : a < min u b <;> by_cases h₂ : c < min u d <;>
      simp [optional_eq, h₁, h₂, List.pairwise_cons] <;> omega
  · intro p hp
    simp only [List.mem_append] at hp
    cases hp with
    | inl hp =>
      by_cases h₁ : a < min u b
      · simp [optional_eq, h₁] at hp
        rcases hp with rfl
        omega
      · simp [optional_eq, h₁] at hp
    | inr hp =>
      by_cases h₂ : c < min u d
      · simp [optional_eq, h₂] at hp
        rcases hp with rfl
        omega
      · simp [optional_eq, h₂] at hp

theorem valid_pairwise {u : Nat} {ys : List Nat} (hv : valid u ys) : ys.Pairwise (· ≤ ·) := hv.1

theorem valid_lt {u : Nat} {ys : List Nat} (hv : valid u ys) {y : Nat} (hy : y ∈ ys) : y < u := hv.2 y hy

theorem getD_eq_getElem {xs : List Nat} {i : Nat} (hi : i < xs.length) :
    xs.getD i 0 = xs[i] := by
  simp [List.getD, List.getElem?_eq_getElem hi]

theorem filter_prefix (p : Nat → Bool) (xs : List Nat) (i : Nat)
    (hi : i < (xs.filter p).length) :
    ∃ j, ∃ h : j < xs.length, i ≤ j ∧ p (xs[j]'h) = true := by
  induction xs generalizing i with
  | nil => simp at hi
  | cons x xs ih =>
      by_cases hp : p x = true
      · simp [hp] at hi
        cases i with
        | zero => exact ⟨0, Nat.zero_lt_succ _, Nat.le_refl _, hp⟩
        | succ i =>
            have hi' : i < (xs.filter p).length := by omega
            obtain ⟨j, hj, hij, hpj⟩ := ih i hi'
            exact ⟨j + 1, Nat.succ_lt_succ hj, by omega, by simpa using hpj⟩
      · simp [hp] at hi
        obtain ⟨j, hj, hij, hpj⟩ := ih i hi
        exact ⟨j + 1, Nat.succ_lt_succ hj, by omega, by simpa using hpj⟩

theorem getD_toArray (xs : List Nat) (i : Nat) :
    xs.toArray[i]?.getD 0 = xs.getD i 0 := by
  by_cases hi : i < xs.length
  · have ha : i < xs.toArray.size := by simpa using hi
    rw [Array.getElem?_eq_getElem ha, Option.getD_some, List.getElem_toArray ha]
    simp [List.getD, List.getElem?_eq_getElem hi]
  · have ha : xs.toArray.size ≤ i := by simpa using hi
    rw [Array.getElem?_eq_none ha]
    simp [List.getD, List.getElem?_eq_none (by omega : xs.length ≤ i)]

theorem searchBound_cut {xs : Array Nat} (v fuel lo hi : Nat)
    (hlo : lo ≤ hi) (hhi : hi ≤ xs.size) (hf : hi - lo < 2 ^ fuel)
    (hbelow : ∀ j, j < lo → xs.toList.getD j 0 < v)
    (habove : ∀ j, hi ≤ j → j < xs.toList.length → v ≤ xs.toList.getD j 0)
    (hs : xs.toList.Pairwise (· ≤ ·)) :
    Cut xs.toList v (searchBound xs v fuel lo hi) ∧
      lo ≤ searchBound xs v fuel lo hi ∧ searchBound xs v fuel lo hi ≤ hi := by
  induction fuel generalizing lo hi with
  | zero =>
    have h2 : (2 : Nat) ^ 0 = 1 := by simp
    have heq : lo = hi := by omega
    subst hi
    exact ⟨⟨hbelow, habove⟩, ⟨by simp [searchBound], by simp [searchBound]⟩⟩
  | succ fuel ih =>
    by_cases hge : lo ≥ hi
    · have heq : lo = hi := by omega
      subst hi
      simp only [searchBound, hge, ↓reduceIte]
      exact ⟨⟨hbelow, habove⟩, ⟨by simp [searchBound], by simp [searchBound]⟩⟩
    · have hlt : lo < hi := by omega
      let mid := (lo + hi) / 2
      have hml : lo ≤ mid := by omega
      have hmh : mid < hi := by omega
      have hmid : mid < xs.size := by omega
      have hmidlen : mid < xs.toList.length := by simpa using hmid
      have hval : xs[mid]?.getD 0 = xs[mid] := by
        rw [Array.getElem?_eq_getElem hmid, Option.getD_some]
      have hlistval : xs.toList.getD mid 0 = xs[mid] := by
        rw [← getD_toArray xs.toList mid, Array.getElem?_eq_getElem hmid, Option.getD_some]
      have hpow : (2 : Nat) ^ (fuel + 1) = 2 * 2 ^ fuel := by
        simp [Nat.pow_succ, Nat.mul_comm]
      rw [searchBound]
      simp only [hge, ↓reduceIte]
      change Cut xs.toList v
          (if xs[mid]?.getD 0 < v then searchBound xs v fuel (mid + 1) hi
            else searchBound xs v fuel lo mid) ∧
        lo ≤ (if xs[mid]?.getD 0 < v then searchBound xs v fuel (mid + 1) hi
          else searchBound xs v fuel lo mid) ∧
        (if xs[mid]?.getD 0 < v then searchBound xs v fuel (mid + 1) hi
          else searchBound xs v fuel lo mid) ≤ hi
      rw [hval]
      by_cases hv : xs[mid] < v
      · rw [ite_eq_left hv]
        have hbelow' : ∀ j, j < mid + 1 → xs.toList.getD j 0 < v := by
          intro j hj
          by_cases heq : j = mid
          · subst j
            rw [hlistval]
            exact hv
          · have hjm : j < mid := by omega
            have hjlen : j < xs.toList.length := by
              simpa using (by omega : j < xs.size)
            by_cases hjl : j < lo
            · exact hbelow j hjl
            · have hrel : xs.toList.getD j 0 ≤ xs.toList.getD mid 0 := by
                have hpair := hs.rel_getElem_of_lt hjlen hmidlen hjm
                rw [← getD_eq_getElem hjlen, ← getD_eq_getElem hmidlen] at hpair
                exact hpair
              rw [hlistval] at hrel
              omega
        have hf' : hi - (mid + 1) < 2 ^ fuel := by
          rw [hpow] at hf
          omega
        have hres := ih (mid + 1) hi (by omega) (by omega) hf' hbelow' habove
        obtain ⟨hc, hlb, hub⟩ := hres
        exact ⟨hc, by omega, hub⟩
      · rw [ite_eq_right hv]
        have habove' : ∀ j, mid ≤ j → j < xs.toList.length → v ≤ xs.toList.getD j 0 := by
          intro j hj hjlen
          by_cases heq : j = mid
          · subst j
            rw [hlistval]
            omega
          · have hmj : mid < j := by omega
            by_cases hjh : hi ≤ j
            · exact habove j hjh hjlen
            · have hrel : xs.toList.getD mid 0 ≤ xs.toList.getD j 0 := by
                have hpair := hs.rel_getElem_of_lt hmidlen hjlen hmj
                rw [← getD_eq_getElem hmidlen, ← getD_eq_getElem hjlen] at hpair
                exact hpair
              rw [hlistval] at hrel
              omega
        have hf' : mid - lo < 2 ^ fuel := by
          rw [hpow] at hf
          omega
        have hres := ih lo mid hml (by omega) hf' hbelow habove'
        obtain ⟨hc, hlb, hub⟩ := hres
        exact ⟨hc, hlb, by omega⟩

theorem length_filter_lt_ge {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {v i : Nat}
    (hi : i < ys.length) (hlt : ys[i] < v) :
    i + 1 ≤ (ys.filter (fun x => decide (x < v))).length := by
  induction ys generalizing i with
  | nil => simp at hi
  | cons y ys ih =>
      cases i with
      | zero =>
          have hy : y < v := by simpa using hlt
          simp [hy]
      | succ i =>
          have hi' : i < ys.length := by simpa using hi
          have hlt' : ys[i] < v := by simpa using hlt
          have htail := ih hs.tail hi' hlt'
          by_cases hy : y < v
          · simp [hy]
            omega
          · have hymem : ys[i] ∈ ys := List.getElem_mem hi'
            have hyle : y ≤ ys[i] := List.rel_of_pairwise_cons hs hymem
            exfalso
            omega

theorem filter_length_ge_succ_of_sorted_lt {ys : List Nat}
    (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {j : Nat}
    (hj : j < ys.length) (hjv : ys[j]'hj < v) :
    j + 1 ≤ (ys.filter (fun x => decide (x < v))).length := by
  induction ys generalizing j with
  | nil => simp at hj
  | cons y ys ih =>
      cases j with
      | zero =>
          simp at hjv ⊢
          simp [hjv]
      | succ j =>
          have hs' := hs.tail
          have hjs : j < ys.length := by simpa using hj
          have htailv : ys[j]'hjs < v := by simpa using hjv
          have hres := ih hs' hjs htailv
          by_cases hy : y < v
          · simp [hy] at hres ⊢
            omega
          · have hmem : ys[j]'hjs ∈ ys := List.getElem_mem _
            have hy_le : y ≤ ys[j]'hjs := List.rel_of_pairwise_cons hs hmem
            omega

theorem length_filter_lt_le {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {v i : Nat}
    (hi : i < ys.length) (hge : v ≤ ys[i]) :
    (ys.filter (fun x => decide (x < v))).length ≤ i := by
  induction ys generalizing i with
  | nil => simp at hi
  | cons y ys ih =>
      cases i with
      | zero =>
          have hyge : v ≤ y := by simpa using hge
          have hnil : ys.filter (fun x => decide (x < v)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro z hz
            simp only [decide_eq_true_eq]
            have hyz : y ≤ z := List.rel_of_pairwise_cons hs hz
            omega
          simp [hyge, hnil]
      | succ i =>
          have hi' : i < ys.length := by simpa using hi
          have hge' : v ≤ ys[i] := by simpa using hge
          have htail := ih hs.tail hi' hge'
          by_cases hy : y < v
          · simp [hy]
            omega
          · simp [hy]
            omega

theorem cut_unique {xs : List Nat} {v i j : Nat}
    (hilen : i ≤ xs.length) (hjlen : j ≤ xs.length)
    (hi : Cut xs v i) (hj : Cut xs v j) : i = j := by
  apply Nat.le_antisymm
  · apply Nat.le_of_not_gt
    intro hnot
    have hji : j < i := by omega
    have hjxs : j < xs.length := Nat.lt_of_lt_of_le hji hilen
    have hlt : xs.getD j 0 < v := hi.1 j hji
    have hge : v ≤ xs.getD j 0 := hj.2 j (Nat.le_refl _) hjxs
    omega
  · apply Nat.le_of_not_gt
    intro hnot
    have hij : i < j := by omega
    have hixs : i < xs.length := Nat.lt_of_lt_of_le hij hjlen
    have hlt : xs.getD i 0 < v := hj.1 i hij
    have hge : v ≤ xs.getD i 0 := hi.2 i (Nat.le_refl _) hixs
    omega

theorem filter_interval_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    (ys.filter (fun y => decide (y < b))).length =
      (ys.filter (fun y => decide (y < a))).length +
        (ys.filter (fun y => decide (a ≤ y && y < b))).length := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
    have hs' := hs.tail
    by_cases hxa : x < a
    · have hxb : x < b := by omega
      simp [hxa, hxb, ih hs'] <;> omega
    · by_cases hxb : x < b
      · have hax : a ≤ x := by omega
        have hnil : xs.filter (fun y => decide (y < a)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        have hfilter : xs.filter (fun y => decide (y < b)) =
            xs.filter (fun y => decide (a ≤ y && y < b)) := by
          apply List.filter_congr
          intro y hy
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          by_cases hyb : y < b
          · simp [hyb, Nat.le_trans hax hxy]
          · simp [hyb]
        simp [hxa, hxb, hax, hnil, hfilter]
      · have hxa' : a ≤ x := by omega
        have hxb' : b ≤ x := by omega
        have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        have hnil_b : xs.filter (fun y => decide (y < b)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        have hnil_ab : xs.filter (fun y => decide ((decide (a ≤ y) && decide (y < b)) = true)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          by_cases hya : a ≤ y <;> by_cases hyb : y < b <;> simp [hya, hyb] <;> omega
        have hnil_ab' : xs.filter (fun y => decide (a ≤ y) && decide (y < b)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          by_cases hya : a ≤ y <;> by_cases hyb : y < b <;> simp [hya, hyb] <;> omega
        simp [hxa, hxb, hnil_a, hnil_b, hnil_ab, hnil_ab']

theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    ys.filter (fun x => decide (x < b)) =
      ys.filter (fun x => decide (x < a)) ++
        ys.filter (fun x => decide (a ≤ x && x < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
      have hs' := hs.tail
      by_cases hxa : x < a
      · have hxb : x < b := by omega
        simp [hxa, hxb, ih hs']
      · by_cases hxb : x < b
        · have hax : a ≤ x := by omega
          have hnil : xs.filter (fun y => decide (y < a)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hax, hnil, ih hs']
        · have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          have hnil_ab : xs.filter (fun y => decide (a ≤ y && y < b)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq, Bool.and_eq_true]
            intro hay
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hnil_a, hnil_ab, ih hs']

theorem countP_lt_split {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    ys.countP (fun y => decide (y < b)) =
      ys.countP (fun y => decide (y < a)) + ys.countP (fun y => decide (a ≤ y && y < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
      have hs' := hs.tail
      by_cases hxa : x < a
      · have hxb : x < b := by omega
        simp [hxa, hxb, ih hs'] <;> omega
      · by_cases hxb : x < b
        · have hax : a ≤ x := by omega
          have hnil_a : xs.countP (fun y => decide (y < a)) = 0 := by
            apply List.countP_eq_zero.mpr
            intro y hy
            have hxy := List.rel_of_pairwise_cons hs hy
            simp [show ¬ y < a by omega]
          simp [hxa, hxb, hax, hnil_a, ih hs'] <;> omega
        · have hnil_a : xs.countP (fun y => decide (y < a)) = 0 := by
            apply List.countP_eq_zero.mpr
            intro y hy
            have hxy := List.rel_of_pairwise_cons hs hy
            simp [show ¬ y < a by omega]
          have hnil_ab : xs.countP (fun y => decide (a ≤ y && y < b)) = 0 := by
            apply List.countP_eq_zero.mpr
            intro y hy
            have hxy := List.rel_of_pairwise_cons hs hy
            simpa using (show ¬ (a ≤ y ∧ y < b) by omega)
          simp [hxa, hxb, hnil_a, hnil_ab, ih hs'] <;> omega

theorem drop_take_eq_take_drop {α : Type} (xs : List α) (i j : Nat) (hij : i ≤ j) :
    (xs.drop i).take (j - i) = (xs.take j).drop i := by
  induction xs generalizing i j with
  | nil => simp
  | cons x xs ih =>
    cases i with
    | zero => simp
    | succ i =>
      cases j with
      | zero => omega
      | succ j =>
        simp only [List.drop_succ_cons, List.take_succ_cons, Nat.succ_sub_succ]
        exact ih i j (by omega)


theorem countP_or_of_disjoint {α : Type} (p q : α → Bool) (xs : List α)
    (hdisj : ∀ x ∈ xs, p x = true → q x = false) :
    xs.countP p + xs.countP q = xs.countP (fun x => p x || q x) := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      have htail : ∀ y ∈ xs, p y = true → q y = false := fun y hy => hdisj y (by simp [hy])
      have hih := ih htail
      by_cases hp : p x = true
      · have hq : q x = false := hdisj x (by simp) hp
        simp [hp, hq] at hih ⊢
        omega
      · by_cases hq : q x = true
        · simp [hp, hq] at hih ⊢
          omega
        · simp [hp, hq] at hih ⊢
          omega

theorem div_eq_iff_in_bucket {k w y : Nat} (hw : 0 < w) :
    y / w = k ↔ k * w ≤ y ∧ y < (k + 1) * w := by
  constructor
  · intro h
    constructor
    · rw [← h]
      exact Nat.div_mul_le_self y w
    · rw [← h]
      exact (Nat.div_lt_iff_lt_mul hw).mp (Nat.lt_succ_self (y / w))
  · rintro ⟨hlo, hhi⟩
    apply Nat.le_antisymm
    · apply Nat.le_of_not_gt
      intro hk
      have hk' : k + 1 ≤ y / w := by omega
      have hmul : (k + 1) * w ≤ y := (Nat.le_div_iff_mul_le hw).mp hk'
      omega
    · apply Nat.le_of_not_gt
      intro hk
      have hk' : y / w < k := by omega
      have hlt : y < k * w := (Nat.div_lt_iff_lt_mul hw).mp hk'
      omega

theorem filter_interval_nil_of_ge (ys : List Nat) {a b : Nat} (hba : b ≤ a) :
    ys.filter (fun y => decide (a ≤ y && y < b)) = [] := by
  apply List.filter_eq_nil_iff.mpr
  intro y hy
  simp only [decide_eq_true_eq, Bool.and_eq_true]
  omega

theorem optional_sum {a b : Nat} (f : Nat × Nat → Nat) :
    ((optional a b).map f).sum = if a < b then f (a, b) else 0 := by
  by_cases h : a < b
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]

theorem eraseDups_nodup {α : Type} [DecidableEq α] [LawfulBEq α] (xs : List α) :
    xs.eraseDups.Nodup := by
  induction h : xs.length using Nat.strongRecOn generalizing xs with
  | ind n ih =>
    cases xs with
    | nil => simp
    | cons a xs =>
      rw [List.eraseDups_cons, List.nodup_cons]
      constructor
      · intro ha
        have hf := List.mem_eraseDups.mp ha
        have hm := List.mem_filter.mp hf
        simp at hm
      · apply ih ((xs.filter fun b => !(b == a)).length)
        · have hle := List.length_filter_le (l := xs) (p := fun b => !(b == a))
          have hn : n = xs.length + 1 := by simpa using h.symm
          omega
        · rfl


theorem countP_zipIdx_aux (ys : List Nat) (p : Nat → Bool) (off : Nat) :
    ys.countP p = (ys.zipIdx off).countP (fun q => p q.1) := by
  induction ys generalizing off with
  | nil => simp [List.zipIdx]
  | cons y ys ih =>
      by_cases hp : p y <;> simpa [List.zipIdx_cons, hp] using ih (off + 1)

theorem gen_step {acc done rest : List Nat} {b : Nat}
    (h : GenInv acc done (b :: rest)) :
    GenInv (step acc b) (done ++ [b]) rest := by
  rcases h with ⟨hA, hB, hC, hD, hE, hF⟩
  have hb_lt : ∀ r ∈ rest, b < r := (List.pairwise_cons.mp hF).1
  have hdone_lt_b : ∀ d ∈ done, d < b := fun d hd => hE d hd b (by simp)
  have bound_of_bits : ∀ z, (∀ i, z.testBit i = true → i ∈ done) → z < 2 ^ b := by
    intro z hz
    apply Nat.lt_pow_two_of_testBit
    intro i hi
    by_cases hzi : z.testBit i = true
    · have hib := hdone_lt_b i (hz i hzi)
      omega
    · simpa using hzi
  have hA' : ∀ z ∈ step acc b, ∀ i, z.testBit i = true → i ∈ done ++ [b] := by
    intro z hz i hzi
    simp only [step, List.mem_append, List.mem_map] at hz
    rcases hz with hza | ⟨a, ha, rfl⟩
    · exact List.mem_append_left _ (hA z hza i hzi)
    · have habound : a < 2 ^ b := bound_of_bits a (hA a ha)
      have hor : a ||| 2 ^ b = a + 2 ^ b := Nat.or_two_pow_eq_add_of_lt habound
      rw [← hor] at hzi
      simp only [Nat.testBit_or, Bool.or_eq_true] at hzi
      rcases hzi with hzi | hzi
      · exact List.mem_append_left _ (hA a ha i hzi)
      · have hib : b = i := by simpa [Nat.testBit_two_pow] using hzi
        simp [hib]
  have hB' : ∀ z, (∀ i, z.testBit i = true → i ∈ done ++ [b]) → z ∈ step acc b := by
    intro z hz
    by_cases hzb : z.testBit b = true
    · let a := z ^^^ 2 ^ b
      have ha_bits : ∀ i, a.testBit i = true → i ∈ done := by
        intro i hi
        have hxor : a.testBit i = (z.testBit i ^^ (2 ^ b).testBit i) := by
          dsimp [a]
          exact Nat.testBit_xor z (2 ^ b) i
        rw [hxor] at hi
        by_cases hib : i = b
        · subst i
          simp [hzb] at hi
        · have hbi : b ≠ i := by omega
          have hpowfalse : (2 ^ b).testBit i = false := by
            simp [Nat.testBit_two_pow, hbi]
          have hzi : z.testBit i = true := by simpa [hpowfalse] using hi
          have hi_done' := hz i hzi
          simp only [List.mem_append, List.mem_singleton] at hi_done'
          rcases hi_done' with hid | hibeq
          · exact hid
          · omega
      have ha_in : a ∈ acc := hB a ha_bits
      have habound : a < 2 ^ b := bound_of_bits a ha_bits
      have hor : a ||| 2 ^ b = a + 2 ^ b := Nat.or_two_pow_eq_add_of_lt habound
      have haeq : a + 2 ^ b = z := by
        apply Nat.eq_of_testBit_eq
        intro i
        have hxor : a.testBit i = (z.testBit i ^^ (2 ^ b).testBit i) := by
          dsimp [a]
          exact Nat.testBit_xor z (2 ^ b) i
        by_cases hipow : (2 ^ b).testBit i = true
        · have hib : b = i := by simpa [Nat.testBit_two_pow] using hipow
          subst i
          rw [← hor, Nat.testBit_or]
          have hab : a.testBit b = false := by
            have hx := hxor
            simpa [hzb] using hx
          simp [hab, hzb]
        · have haeq_i : a.testBit i = z.testBit i := by simp [hxor, hipow]
          rw [← hor, Nat.testBit_or]
          simp [haeq_i, hipow]
      simp only [step, List.mem_append, List.mem_map]
      exact Or.inr ⟨a, ha_in, haeq⟩
    · have hbits_done : ∀ i, z.testBit i = true → i ∈ done := by
        intro i hi
        have hid' := hz i hi
        simp only [List.mem_append, List.mem_singleton] at hid'
        rcases hid' with hid | hib
        · exact hid
        · subst i
          exact (hzb hi).elim
      have hz_in := hB z hbits_done
      simp only [step, List.mem_append]
      exact Or.inl hz_in
  have hC' : (step acc b).Pairwise (· < ·) := by
    simp only [step]
    rw [List.pairwise_append]
    refine ⟨hC, ?_, ?_⟩
    · rw [List.pairwise_map]
      exact hC.imp (by intro x y hxy; omega)
    · intro a ha m hm
      simp only [List.mem_map] at hm
      rcases hm with ⟨a', ha', rfl⟩
      have hab := bound_of_bits a (hA a ha)
      omega
  have hD' : (done ++ [b]).Pairwise (· < ·) := by
    rw [List.pairwise_append]
    refine ⟨hD, by simp, ?_⟩
    intro d hd s hs
    simp only [List.mem_singleton] at hs
    subst s
    exact hdone_lt_b d hd
  have hE' : ∀ d ∈ done ++ [b], ∀ r ∈ rest, d < r := by
    intro d hd r hr
    simp only [List.mem_append, List.mem_singleton] at hd
    rcases hd with hd | rfl
    · have hdb := hE d hd b (by simp)
      have hbr := hb_lt r hr
      omega
    · exact hb_lt r hr
  exact ⟨hA', hB', hC', hD', hE', (List.pairwise_cons.mp hF).2⟩

theorem take_filter_prefix {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    ys.take (ys.filter (fun x => decide (x < v))).length =
      ys.filter (fun x => decide (x < v)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
    have hs' := hs.tail
    by_cases hx : x < v
    · simp [hx, ih hs']
    · have hnil : xs.filter (fun y => decide (y < v)) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro y hy
        simp only [decide_eq_true_eq]
        have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
        omega
      simp [hx, hnil]

theorem countP_partition (xs : List (Nat × Nat)) (p : Nat → Bool) (ds : List Nat) :
    xs.countP (fun q => p q.1) =
      (xs.filter (fun q => !ds.contains q.2)).countP (fun q => p q.1) +
        (xs.filter (fun q => ds.contains q.2)).countP (fun q => p q.1) := by
  induction xs with
  | nil => simp
  | cons q xs ih =>
      by_cases hd : ds.contains q.2 <;> by_cases hp : p q.1 <;>
        simp only [List.countP_cons, List.filter_cons, hd, hp, Bool.not_true, Bool.not_false,
          Bool.true_eq_false, Bool.false_eq_true, ↓reduceIte] <;> omega

theorem genInv_base {bs : List Nat} (hbs : bs.Pairwise (· < ·)) : GenInv [0] [] bs := by
  refine ⟨?_, ?_, by simp, by simp, by simp, hbs⟩
  · intro z hz i hi
    simp at hz
    subst z
    simp at hi
  · intro z hz
    have zeq : z = 0 := by
      apply Nat.eq_of_testBit_eq
      intro i
      by_cases hzi : z.testBit i = true
      · exact False.elim (by simpa using hz i hzi)
      · simpa using hzi
    simp [zeq]

theorem sum_map_add_nat {α : Type} (xs : List α) (f g : α → Nat) :
    (xs.map (fun x => f x + g x)).sum = (xs.map f).sum + (xs.map g).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp [ih, Nat.add_assoc, Nat.add_left_comm]

theorem genInv_foldl {acc done bs : List Nat}
    (hbs : bs.Pairwise (· < ·)) (hinv : GenInv acc done bs) :
    GenInv (bs.foldl step acc) (done ++ bs) [] := by
  induction bs generalizing acc done with
  | nil => simpa using hinv
  | cons b bs ih =>
      have hbs' : bs.Pairwise (· < ·) := (List.pairwise_cons.mp hbs).2
      have hinv' : GenInv (step acc b) (done ++ [b]) bs := gen_step hinv
      have happ : (done ++ [b]) ++ bs = done ++ (b :: bs) := by simp [List.append_assoc]
      simpa [happ] using ih hbs' hinv'

theorem range_filter_shift (n : Nat) (q : Nat → Bool) :
    ((List.range (n + 1)).filter q).length =
      (if q 0 then 1 else 0) + ((List.range n).filter (fun j => q (j + 1))).length := by
  induction n with
  | zero =>
      by_cases h0 : q 0 = true <;> simp [h0]
  | succ n ih =>
      rw [List.range_succ, List.filter_append, List.length_append, ih, List.range_succ,
        List.filter_append, List.length_append]
      by_cases h0 : q 0 = true <;> by_cases hn : q (n + 1) = true <;> simp [h0, hn] <;> omega

theorem gen_bits_spec {bs : List Nat} (hbs : bs.Pairwise (· < ·)) :
    GenInv (bs.foldl step [0]) bs [] := by
  simpa using genInv_foldl hbs (genInv_base hbs)

theorem sum_flatMap_nat {α : Type} (xs : List α) (f : α → List Nat) :
    (xs.flatMap f).sum = (xs.map (fun x => (f x).sum)).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih => simp [List.flatMap_cons, List.sum_cons, ih, Nat.add_assoc]

theorem zipIdx_filter_length_aux (ys : List Nat) (ds : List Nat) (p : Nat → Bool) (off : Nat) :
    ((ys.zipIdx off).filter (fun q => ds.contains q.2 && p q.1)).length =
      ((List.range ys.length).filter (fun j => ds.contains (off + j) && p (ys.getD j 0))).length := by
  induction ys generalizing off with
  | nil => simp [List.zipIdx]
  | cons y ys ih =>
      rw [List.zipIdx_cons]
      simp only [List.length_cons]
      rw [range_filter_shift]
      simp only [Nat.add_zero, Nat.zero_add, List.getD_cons_zero]
      have htail :
          ((ys.zipIdx (off + 1)).filter (fun q => ds.contains q.2 && p q.1)).length =
            ((List.range ys.length).filter
              (fun j => ds.contains (off + (j + 1)) && p ((y :: ys).getD (j + 1) 0))).length := by
        rw [ih (off + 1)]
        congr 1
        apply List.filter_congr
        intro j hj
        simp only [List.getD_cons_succ]
        have heq : off + 1 + j = off + (j + 1) := by omega
        rw [heq]
      simp only [List.filter_cons, List.length_cons]
      by_cases h : (ds.contains off && p y) = true
      · rw [h]
        simp only [↓reduceIte, List.length_cons]
        rw [htail]
        omega
      · have hf : (ds.contains off && p y) = false := by
          cases h' : ds.contains off && p y
          · rfl
          · exact False.elim (h h')
        rw [hf]
        simp only [Bool.false_eq_true, ↓reduceIte, Nat.zero_add]
        rw [htail]

theorem deleted_count_eq (ys ds : List Nat) (p : Nat → Bool) :
    ds.eraseDups.countP (fun i => ys[i]?.any p) =
      (ys.zipIdx.filter (fun q => ds.contains q.2 && p q.1)).length := by
  rw [List.countP_eq_length_filter]
  have hlhs : ds.eraseDups.filter (fun i => ys[i]?.any p) =
      ds.eraseDups.filter (fun i => decide (i < ys.length) && p (ys.getD i 0)) := by
    apply List.filter_congr
    intro i hi
    by_cases h : i < ys.length
    · have hsome : ys[i]? = some ys[i] := List.getElem?_eq_getElem h
      have hget : ys.getD i 0 = ys[i] := getD_eq_getElem h
      simp [h, hsome, hget]
    · have hnone : ys[i]? = none := List.getElem?_eq_none (by omega)
      simp [h, hnone]
  rw [hlhs]
  have hperm :
      (ds.eraseDups.filter (fun i => decide (i < ys.length) && p (ys.getD i 0))).Perm
        ((List.range ys.length).filter (fun i => decide (i ∈ ds.eraseDups) && p (ys.getD i 0))) := by
    apply (List.perm_ext_iff_of_nodup ((eraseDups_nodup ds).filter _) (List.nodup_range.filter _)).mpr
    intro i
    constructor
    · intro hi
      rw [List.mem_filter] at hi
      rw [List.mem_filter, List.mem_range]
      simp only [decide_eq_true_eq, Bool.and_eq_true]
      have hids : i ∈ ds := List.mem_eraseDups.mp hi.1
      have hlt : i < ys.length := by
        have := hi.2
        simp only [decide_eq_true_eq, Bool.and_eq_true] at this
        exact this.1
      have hp' : p (ys.getD i 0) = true := by
        have := hi.2
        simp only [decide_eq_true_eq, Bool.and_eq_true] at this
        exact this.2
      exact ⟨hlt, List.mem_eraseDups.mpr hids, hp'⟩
    · intro hi
      rw [List.mem_filter] at hi
      rw [List.mem_range] at hi
      simp only [decide_eq_true_eq, Bool.and_eq_true] at hi
      rw [List.mem_filter]
      simp only [decide_eq_true_eq, Bool.and_eq_true]
      exact ⟨hi.2.1, hi.1, hi.2.2⟩
  have hright :
      ((List.range ys.length).filter (fun i => decide (i ∈ ds.eraseDups) && p (ys.getD i 0))).length =
        ((List.range ys.length).filter (fun j => ds.contains j && p (ys.getD j 0))).length := by
    congr 1
    apply List.filter_congr
    intro j hj
    simp [List.mem_eraseDups]
  have hz := zipIdx_filter_length_aux ys ds p 0
  simp only [Nat.zero_add] at hz
  have hgoal :
      (ds.eraseDups.filter (fun i => decide (i < ys.length) && p (ys.getD i 0))).length =
        ((List.range ys.length).filter (fun j => ds.contains j && p (ys.getD j 0))).length := by
    rw [← hright]
    exact hperm.length_eq
  rw [hz]
  exact hgoal

theorem filter_two_intervals {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b c d : Nat} (hbc : b ≤ c) :
    ys.filter (fun y => (decide (a ≤ y) && decide (y < b)) ||
                        (decide (c ≤ y) && decide (y < d))) =
      ys.filter (fun y => decide (a ≤ y) && decide (y < b)) ++
        ys.filter (fun y => decide (c ≤ y) && decide (y < d)) := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
    have hs' := hs.tail
    by_cases hp : a ≤ y ∧ y < b
    · have hq : ¬ (c ≤ y ∧ y < d) := by omega
      simp [hp, hq, decide_eq_true_eq, ih hs']
    · by_cases hq : c ≤ y ∧ y < d
      · have hpnil : ys.filter (fun z => decide (a ≤ z) && decide (z < b)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro z hz hzpred
          have hzpred' := Bool.and_eq_true_iff.mp hzpred
          have haz : a ≤ z := of_decide_eq_true hzpred'.1
          have hzb : z < b := of_decide_eq_true hzpred'.2
          have hzy : y ≤ z := List.rel_of_pairwise_cons hs hz
          omega
        simp [hp, hq, hpnil, decide_eq_true_eq, ih hs']
      · simp [hp, hq, decide_eq_true_eq, ih hs']

theorem mem_gen_bits {bs : List Nat} (hbs : bs.Pairwise (· < ·)) (z : Nat) :
    z ∈ bs.foldl step [0] ↔ ∀ i, z.testBit i = true → i ∈ bs := by
  have h := gen_bits_spec hbs
  exact ⟨fun hz i hi => h.1 z hz i hi, fun hz => h.2.1 z hz⟩

theorem take_sum_split (ys : List Nat) (p q : Nat) (hpq : p ≤ q) :
    (ys.take q).sum = (ys.take p).sum + ((ys.drop p).take (q - p)).sum := by
  have hlist : ys.take q = ys.take p ++ (ys.drop p).take (q - p) := by
    calc
      ys.take q = (ys.take q).take p ++ (ys.take q).drop p :=
        (List.take_append_drop p (ys.take q)).symm
      _ = ys.take p ++ (ys.drop p).take (q - p) := by
        rw [List.take_take, Nat.min_eq_left hpq, List.drop_take]
  rw [hlist, List.sum_append]

theorem count_cons_add {α : Type} [DecidableEq α] [LawfulBEq α]
    (a : α) (xs : List α) (x : α) :
    (a :: xs).count x = xs.count x + if x = a then 1 else 0 := by
  by_cases hxa : x = a
  · subst x
    simp [List.count_cons_self]
  · rw [List.count_cons_of_ne (Ne.symm hxa)]
    simp [hxa]

theorem pairwise_gen_bits {bs : List Nat} (hbs : bs.Pairwise (· < ·)) :
    (bs.foldl step [0]).Pairwise (· < ·) := (gen_bits_spec hbs).2.2.1

theorem sum_map_perm {α : Type} (f : α → Nat) {l₁ l₂ : List α}
    (h : l₁.Perm l₂) : (l₁.map f).sum = (l₂.map f).sum := by
  induction h with
  | nil => rfl
  | cons a h ih => simp [ih]
  | swap a b l => simp [Nat.add_comm, Nat.add_left_comm, Nat.add_assoc]
  | trans h₁ h₂ ih₁ ih₂ => exact ih₁.trans ih₂

theorem range_pairwise (n : Nat) : (List.range n).Pairwise (· < ·) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.pairwise_append]
      refine ⟨ih, by simp, ?_⟩
      intro a ha b hb
      simp only [List.mem_singleton] at hb
      subst b
      exact List.mem_range.mp ha

theorem sum_zero_map {α : Type} (xs : List α) (f : α → Nat)
    (h : ∀ x ∈ xs, f x = 0) : (xs.map f).sum = 0 := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    have hx := h x (by simp)
    have ht := ih (fun y hy => h y (by simp [hy]))
    simp [hx, ht]

theorem sum_indicator_nodup {α : Type} [DecidableEq α] (xs : List α)
    (hnd : xs.Nodup) (a : α) (v : Nat) (ha : a ∈ xs) :
    (xs.map (fun x => if x = a then v else 0)).sum = v := by
  induction xs with
  | nil => simp at ha
  | cons b bs ih =>
    have hnd' := List.nodup_cons.mp hnd
    by_cases hba : b = a
    · subst b
      have hz := sum_zero_map bs (fun x => if x = a then v else 0)
        (fun x hx => by
          have hxa : x ≠ a := by
            intro heq
            subst x
            exact hnd'.1 hx
          simp [hxa])
      simp [hz]
    · have hmem : a ∈ bs := by
        grind
      simp [hba, ih hnd'.2 hmem]

theorem sum_beq_indicator_nodup {α : Type} [DecidableEq α] [LawfulBEq α]
    (xs : List α) (hnd : xs.Nodup) (a : α) (v : Nat) (ha : a ∈ xs) :
    (xs.map (fun x => if a == x then v else 0)).sum = v := by
  calc
    (xs.map (fun x => if a == x then v else 0)).sum =
        (xs.map (fun x => if x = a then v else 0)).sum := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro x hx
      by_cases hxa : x = a
      · subst x
        simp
      · by_cases hbeq : a == x
        · exact False.elim (hxa (beq_iff_eq.mp hbeq).symm)
        · simp [hxa, hbeq]
    _ = v := sum_indicator_nodup xs hnd a v ha

theorem sum_count_mul_eq {α : Type} [DecidableEq α] [LawfulBEq α]
    (ds xs : List α) (f : α → Nat) (hnd : ds.Nodup)
    (hmem : ∀ x ∈ xs, x ∈ ds) :
    (ds.map (fun x => xs.count x * f x)).sum = (xs.map f).sum := by
  induction xs with
  | nil =>
      simpa using (sum_zero_map ds (fun _ => 0) (by simp))
  | cons a xs ih =>
    have hmem' : ∀ x ∈ xs, x ∈ ds := fun x hx => hmem x (by simp [hx])
    have ha : a ∈ ds := hmem a (by simp)
    have ih' := ih hmem'
    rw [List.map_cons, List.sum_cons, ← ih']
    rw [show ds.map (fun x => (a :: xs).count x * f x) =
        ds.map (fun x => xs.count x * f x + (if x = a then f a else 0)) from by
      apply List.map_congr_left
      intro x hx
      rw [count_cons_add]
      by_cases hxa : x = a <;> simp [hxa, Nat.add_mul]]
    rw [sum_map_add_nat, sum_indicator_nodup ds hnd a (f a) ha]
    omega

theorem sum_map_eraseDups_count_mul {α : Type} [DecidableEq α] [LawfulBEq α]
    (xs : List α) (f : α → Nat) :
    (xs.eraseDups.map (fun x => xs.count x * f x)).sum = (xs.map f).sum := by
  exact sum_count_mul_eq xs.eraseDups xs f (eraseDups_nodup xs)
    (fun x hx => by simpa [List.mem_eraseDups] using hx)

theorem and_eq_self_iff_bits (x y : Nat) :
    (y &&& x = y) ↔ ∀ i, y.testBit i = true → x.testBit i = true := by
  constructor
  · intro h i hi
    have htest := congrArg (fun n : Nat => n.testBit i) h
    simpa [Nat.testBit_and, hi] using htest
  · intro h
    apply Nat.eq_of_testBit_eq
    intro i
    simp only [Nat.testBit_and]
    by_cases hi : y.testBit i = true
    · simp [hi, h i hi]
    · simp [hi]

theorem member_cons {a b : Nat} {rs : Ranges} {y : Nat} :
    member ((a, b) :: rs) y = (inR a b y || member rs y) := by
  simp [member]

theorem member_lower_bound {rs : Ranges} {b y : Nat}
    (hb : ∀ p ∈ rs, b ≤ p.1) (hm : member rs y = true) : b ≤ y := by
  unfold member at hm
  rw [List.any_eq_true] at hm
  rcases hm with ⟨p, hpm, hpred⟩
  have hbp := hb p hpm
  simp only [decide_eq_true_eq, Bool.and_eq_true] at hpred
  omega

theorem filter_member_cons_of_ordered {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} {rs : Ranges}
    (hb : ∀ p ∈ rs, b ≤ p.1) (hrs : rs.Pairwise (fun p q => p.2 ≤ q.1)) :
    ys.filter (fun y => member ((a, b) :: rs) y) =
      ys.filter (fun y => inR a b y) ++ ys.filter (fun y => member rs y) := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
      have hs' : ys.Pairwise (· ≤ ·) := hs.tail
      have ih' := ih hs'
      by_cases h₁ : inR a b y = true
      · have hnot : ¬ member rs y = true := by
          intro hm
          have hby := member_lower_bound hb hm
          simp only [inR, decide_eq_true_eq, Bool.and_eq_true] at h₁
          omega
        have h₂ : member rs y = false := by simpa [hnot]
        simp [member_cons, h₁, h₂]
        exact ih'
      · by_cases h₂ : member rs y = true
        · have hby : b ≤ y := member_lower_bound hb h₂
          have hnil : ys.filter (fun z => inR a b z) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro z hz
            simp only [inR, decide_eq_true_eq, Bool.and_eq_true]
            intro haz
            have hyz : y ≤ z := List.rel_of_pairwise_cons hs hz
            omega
          simpa [member_cons, h₁, h₂, hnil] using ih'
        · simp [member_cons, h₁, h₂]
          exact ih'

theorem filter_member_eq_flatMap {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {rs : Ranges} (hrs : rs.Pairwise (fun p q => p.2 ≤ q.1))
    (hrs_wf : ∀ p ∈ rs, p.1 ≤ p.2) :
    ys.filter (fun y => member rs y) =
      rs.flatMap (fun (a, b) => ys.filter (fun y => inR a b y)) := by
  induction rs with
  | nil => simp [member]
  | cons p rs ih =>
      obtain ⟨a, b⟩ := p
      simp only [List.flatMap_cons]
      have hb : ∀ q ∈ rs, b ≤ q.1 := fun q hq => (List.pairwise_cons.mp hrs).1 q hq
      have hrs' := (List.pairwise_cons.mp hrs).2
      have hrs_wf' : ∀ q ∈ rs, q.1 ≤ q.2 :=
        fun q hq => hrs_wf q (List.mem_cons_of_mem _ hq)
      rw [filter_member_cons_of_ordered hs hb hrs', ih hrs' hrs_wf']

theorem optional_eq_opt (a b : Nat) :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b = opt a b := rfl

theorem sum_map_filter_ne_count {α : Type} [DecidableEq α] [LawfulBEq α]
    (xs : List α) (a : α) (f : α → Nat) :
    (xs.map f).sum = xs.count a * f a + ((xs.filter (fun b => ! b == a)).map f).sum := by
  induction xs with
  | nil => simp
  | cons b bs ih =>
    by_cases hba : b = a
    · subst b
      rw [List.count_cons_self]
      simp only [List.map_cons, List.sum_cons]
      have hkeep : (a == a) = true := by simp
      simp [hkeep]
      rw [ih]
      rw [Nat.add_mul, Nat.one_mul]
      omega
    · rw [List.count_cons_of_ne hba]
      simp only [List.map_cons, List.sum_cons]
      have hdrop : (b == a) = false := by simp [beq_iff_eq, hba]
      simp [hdrop, ih]
      omega

theorem lt_min_iff_of_ltu {u b y : Nat} (hyu : y < u) :
    y < min u b ↔ y < b := by
  constructor
  · intro h
    exact Nat.lt_of_lt_of_le h (Nat.min_le_right u b)
  · intro h
    by_cases hb : b ≤ u
    · rw [Nat.min_eq_right hb]
      exact h
    · rw [Nat.min_eq_left (by omega)]
      exact hyu

end V1

namespace V2
abbrev opt := TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional

theorem optional_eq (a b : Nat) :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b = if a < b then [(a, b)] else [] := rfl

theorem optional_none {a b : Nat} (h : ¬ a < b) : optional a b = [] := by
  simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]

theorem member_optional_iff {a b y : Nat} :
    member (opt a b) y ↔ a ≤ y ∧ y < b := by
  by_cases h : a < b
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h, member]
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h, member]; omega

theorem optional_some {a b : Nat} (h : a < b) : optional a b = [(a, b)] := by
  simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]

theorem optional_append_ordered (a b c d u : Nat) (hbc : b ≤ c) :
    (opt a (min u b) ++ opt c (min u d)).Pairwise (fun p q => p.2 ≤ q.1) ∧
      ∀ p ∈ opt a (min u b) ++ opt c (min u d), p.1 ≤ p.2 := by
  refine ⟨?_, ?_⟩
  · by_cases h₁ : a < min u b <;> by_cases h₂ : c < min u d <;>
      simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h₁, h₂, List.pairwise_cons] <;> omega
  · intro p hp
    simp only [List.mem_append] at hp
    rcases hp with hp | hp
    · by_cases h₁ : a < min u b <;>
        simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h₁] at hp <;>
        (rcases hp with rfl; omega)
    · by_cases h₂ : c < min u d <;>
        simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h₂] at hp <;>
        (rcases hp with rfl; omega)

theorem getD_eq_getElem {xs : List Nat} {i : Nat} (hi : i < xs.length) :
    xs.getD i 0 = xs[i] := by
  simp [List.getD, hi]

theorem valid_pairwise {u : Nat} {ys : List Nat} (hv : valid u ys) :
    ys.Pairwise (· ≤ ·) := hv.1

theorem getD_toArray (xs : List Nat) (i : Nat) :
    xs.toArray[i]?.getD 0 = xs.getD i 0 := by
  by_cases hi : i < xs.length
  · have ha : i < xs.toArray.size := by simpa using hi
    rw [Array.getElem?_eq_getElem ha, Option.getD_some, List.getElem_toArray ha]
    simp [List.getD, hi]
  · have ha : xs.toArray.size ≤ i := by simpa using hi
    rw [Array.getElem?_eq_none ha]
    simp [List.getD, hi]

theorem optional_ordered (a b : Nat) :
    (optional a b).Pairwise (fun p q => p.2 ≤ q.1) ∧
      ∀ p ∈ optional a b, p.1 ≤ p.2 := by
  by_cases h : a < b
  · simp [optional_eq, h, Nat.le_of_lt h]
  · simp [optional_eq, h]

theorem valid_lt {u : Nat} {ys : List Nat} (hv : valid u ys) {y : Nat}
    (hy : y ∈ ys) : y < u := hv.2 y hy

theorem filter_member_cons_of_ordered {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} {rs : Ranges}
    (hb : ∀ p ∈ rs, b ≤ p.1) (_hrs : rs.Pairwise (fun p q => p.2 ≤ q.1)) :
    ys.filter (fun y => member ((a, b) :: rs) y) =
      ys.filter (fun y => decide (a ≤ y) && decide (y < b)) ++ ys.filter (fun y => member rs y) := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
    have ih' := ih hs.tail
    have hPy : member ((a, b) :: rs) y =
        ((decide (a ≤ y) && decide (y < b)) || member rs y) := by
      rfl
    by_cases hp : (decide (a ≤ y) && decide (y < b)) = true
    · have hq : member rs y = false := by
        cases hmem : member rs y with
        | false => rfl
        | true =>
          simp only [member] at hmem
          rw [List.any_eq_true] at hmem
          rcases hmem with ⟨p, hpm, hpred⟩
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hpred
          have hbp := hb p hpm
          have hp' : a ≤ y ∧ y < b := by simpa [Bool.and_eq_true] using hp
          omega
      simp only [List.filter_cons]
      rw [ih']
      simp [hPy, hp, hq]
    · have hp' : (decide (a ≤ y) && decide (y < b)) = false := by
        cases h : (decide (a ≤ y) && decide (y < b)) <;> simp_all
      by_cases hq : member rs y = true
      · have hyge : b ≤ y := by
          have hqmem := hq
          simp only [member] at hqmem
          rw [List.any_eq_true] at hqmem
          rcases hqmem with ⟨p, hpm, hpred⟩
          have hbp := hb p hpm
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hpred
          omega
        have hnil : ys.filter (fun z => decide (a ≤ z) && decide (z < b)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro z hz hzmem
          simp only [Bool.and_eq_true, decide_eq_true_eq] at hzmem
          have hyz : y ≤ z := List.rel_of_pairwise_cons hs hz
          omega
        simp only [List.filter_cons]
        rw [ih']
        simp [hPy, hp', hq, hnil]
      · have hq' : member rs y = false := by
          cases h : member rs y <;> simp_all
        simp only [List.filter_cons]
        rw [ih']
        simp [hPy, hp', hq']


theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) :
    ys.filter (fun x => decide (x < b)) =
      ys.filter (fun x => decide (x < a)) ++
        ys.filter (fun y => decide (a ≤ y) && decide (y < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
    have hs' := hs.tail
    by_cases hxa : x < a
    · have hxb : x < b := by omega
      simp [hxa, hxb, ih hs']
    · by_cases hxb : x < b
      · have hax : a ≤ x := by omega
        have hnil : xs.filter (fun y => decide (y < a)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hax, hnil, ih hs']
      · have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        have hnil_ab : xs.filter (fun y => decide (a ≤ y) && decide (y < b)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy
          simp only [Bool.and_eq_true, decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hnil_a, hnil_ab, ih hs']

theorem filter_member_eq_flatMap {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {rs : Ranges} (hrs : rs.Pairwise (fun p q => p.2 ≤ q.1))
    (hrs_wf : ∀ p ∈ rs, p.1 ≤ p.2) :
    ys.filter (fun y => member rs y) =
      rs.flatMap (fun p => ys.filter (fun y => decide (p.1 ≤ y) && decide (y < p.2))) := by
  induction rs with
  | nil => simp [member]
  | cons p rs ih =>
      obtain ⟨a, b⟩ := p
      simp only [List.flatMap_cons]
      have hb : ∀ q ∈ rs, b ≤ q.1 := fun q hq => (List.pairwise_cons.mp hrs).1 q hq
      have hrs' := (List.pairwise_cons.mp hrs).2
      have hrs_wf' : ∀ q ∈ rs, q.1 ≤ q.2 := fun q hq => hrs_wf q (by simp [hq])
      rw [filter_member_cons_of_ordered hs hb hrs', ih hrs' hrs_wf']


theorem drop_take_eq_take_drop {α : Type} (xs : List α) (i j : Nat) (hij : i ≤ j) :
    (xs.drop i).take (j - i) = (xs.take j).drop i := by
  induction xs generalizing i j with
  | nil => simp
  | cons x xs ih =>
      cases i with
      | zero => simp
      | succ i =>
          cases j with
          | zero => omega
          | succ j =>
              simp only [List.drop_succ_cons, List.take_succ_cons, Nat.succ_sub_succ]
              exact ih i j (by omega)

theorem eraseDups_nodup (xs : List Nat) : xs.eraseDups.Nodup := by
  let motive : Nat → Prop := fun n => ∀ xs : List Nat, xs.length = n → xs.eraseDups.Nodup
  have H : ∀ n, motive n := by
    intro n
    induction n using Nat.strongRecOn with
    | ind n ih =>
        intro xs hlen
        cases xs with
        | nil => simp
        | cons a xs =>
            rw [List.eraseDups_cons, List.nodup_cons]
            constructor
            · intro ha
              have hf := List.mem_filter.mp (List.mem_eraseDups.mp ha)
              simpa using hf.2
            · have hlen' : xs.length + 1 = n := by simpa using hlen
              have hlt : (xs.filter (fun b => !b == a)).length < n := by
                have hle : (xs.filter (fun b => !b == a)).length ≤ xs.length := List.length_filter_le _ _
                omega
              exact ih _ hlt _ rfl
  exact H xs.length xs rfl


theorem take_filter_prefix {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    ys.take (ys.filter (fun x => decide (x < v))).length =
      ys.filter (fun x => decide (x < v)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
      have hs' := hs.tail
      by_cases hx : x < v
      · simp [hx, ih hs']
      · have hnil : xs.filter (fun y => decide (y < v)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hx, hnil]

theorem member_cons {a b : Nat} {rs : Ranges} {y : Nat} :
    member ((a, b) :: rs) y = (decide (a ≤ y && y < b) || member rs y) := by
  simp [member]

theorem count_cons_add {α : Type} [DecidableEq α] [LawfulBEq α]
    (a : α) (xs : List α) (x : α) :
    (a :: xs).count x = xs.count x + if x = a then 1 else 0 := by
  by_cases hxa : x = a
  · subst x
    rw [List.count_cons_self]
    simp
  · rw [List.count_cons_of_ne (Ne.symm hxa)]
    simp [hxa]

end V2

namespace V3
def opt (a b : Nat) : Ranges :=
  TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b

theorem optional_eq (a b : Nat) :
    optional a b = if a < b then [(a, b)] else [] := rfl

theorem getD_toArray (xs : List Nat) (i : Nat) :
    xs.toArray[i]?.getD 0 = xs.getD i 0 := by
  by_cases hi : i < xs.length
  · have ha : i < xs.toArray.size := by simpa using hi
    rw [Array.getElem?_eq_getElem ha, Option.getD_some]
    simp [List.getD, List.getElem?_eq_getElem hi, List.getElem_toArray ha]
  · have ha : xs.toArray.size ≤ i := by simpa using hi
    rw [Array.getElem?_eq_none ha]
    simp [List.getD, List.getElem?_eq_none (by omega : xs.length ≤ i)]


theorem optional_some {a b : Nat} (h : a < b) : optional a b = [(a, b)] := by
  simp [optional_eq, h]

theorem member_optional_iff {a b y : Nat} :
    member (optional a b) y ↔ a ≤ y ∧ y < b := by
  by_cases h : a < b
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h, member]
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h, member]
    omega

theorem optional_none {a b : Nat} (h : ¬ a < b) : optional a b = [] := by
  simp [optional_eq, h]

theorem optional_ordered (a b : Nat) :
    (optional a b).Pairwise (fun p q => p.2 ≤ q.1) ∧
      ∀ p ∈ optional a b, p.1 ≤ p.2 := by
  by_cases h : a < b
  · simp [optional_eq, h]
    omega
  · simp [optional_eq, h]

theorem take_filter_prefix {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    ys.take (ys.filter (fun x => decide (x < v))).length =
      ys.filter (fun x => decide (x < v)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
    have hs' := hs.tail
    by_cases hx : x < v
    · simp [hx, ih hs']
    · have hnil : xs.filter (fun y => decide (y < v)) = [] := by
        rw [List.filter_eq_nil_iff]
        intro y hy
        simp only [decide_eq_true_eq]
        have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
        omega
      simp [hx, hnil]

theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    ys.filter (fun x => decide (x < b)) =
      ys.filter (fun x => decide (x < a)) ++
        ys.filter (fun x => decide (a ≤ x && x < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
    have hs' := hs.tail
    by_cases hxa : x < a
    · have hxb : x < b := by omega
      simp [hxa, hxb, ih hs']
    · by_cases hxb : x < b
      · have hax : a ≤ x := by omega
        have hnil : xs.filter (fun y => decide (y < a)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hax, hnil, ih hs']
      · have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        have hnil_ab : xs.filter (fun y => decide (a ≤ y && y < b)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq, Bool.and_eq_true]
          intro hay
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hnil_a, hnil_ab, ih hs']

theorem member_cons {a b : Nat} {rs : Ranges} {y : Nat} :
    member ((a, b) :: rs) y = ((decide (a ≤ y) && decide (y < b)) || member rs y) := by
  simp [member]

theorem eraseDups_nodup {α : Type} [DecidableEq α] [LawfulBEq α] (xs : List α) :
    xs.eraseDups.Nodup := by
  let P : Nat → Prop := fun n => ∀ xs : List α, xs.length = n → xs.eraseDups.Nodup
  have hP : ∀ n, P n := by
    intro n
    refine Nat.strongRecOn n ?_
    intro n ih xs hlen
    cases xs with
    | nil => simp
    | cons a xs =>
        rw [List.eraseDups_cons, List.nodup_cons]
        constructor
        · intro ha
          have hf := List.mem_eraseDups.mp ha
          have hm := List.mem_filter.mp hf
          have haa : (a == a) = true := by simp
          simp [haa] at hm
        · apply ih (xs.filter (fun b => ! b == a)).length
          · rw [← hlen, List.length_cons]
            have hle := List.length_filter_le (fun b => ! b == a) xs
            omega
          · rfl
  exact hP xs.length xs rfl

end V3

namespace V4
abbrev opt (a b : Nat) : Ranges :=
  if a < b then [(a, b)] else []

theorem optional_none {a b : Nat} (h : ¬ a < b) : TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b = [] := by
  simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]

theorem optional_some {a b : Nat} (h : a < b) : TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional a b = [(a, b)] := by
  simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h]

theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    ys.filter (fun x => decide (x < b)) =
      ys.filter (fun x => decide (x < a)) ++
        ys.filter (fun x => decide (a ≤ x && x < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
      have hs' := hs.tail
      by_cases hxa : x < a
      · have hxb : x < b := by omega
        simp [hxa, hxb, ih hs']
      · by_cases hxb : x < b
        · have hax : a ≤ x := by omega
          have hnil : xs.filter (fun y => decide (y < a)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hax, hnil, ih hs']
        · have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          have hnil_ab : xs.filter (fun y => decide (a ≤ y && y < b)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq, Bool.and_eq_true]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hnil_a, ih hs']

theorem take_filter_prefix {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    ys.take (ys.filter (fun x => decide (x < v))).length =
      ys.filter (fun x => decide (x < v)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
      have hs' := hs.tail
      by_cases hx : x < v
      · simp [hx, ih hs']
      · have hnil : xs.filter (fun y => decide (y < v)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hx, hnil]

end V4

namespace V5
theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    ys.filter (fun x => decide (x < b)) =
      ys.filter (fun x => decide (x < a)) ++
        ys.filter (fun x => decide (a ≤ x && x < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
    have hs' := hs.tail
    by_cases hxa : x < a
    · have hxb : x < b := by omega
      simp [hxa, hxb, ih hs']
    · by_cases hxb : x < b
      · have hax : a ≤ x := by omega
        have hnil : xs.filter (fun y => decide (y < a)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hax, hnil, ih hs']
      · have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        have hnil_ab : xs.filter (fun y => decide (a ≤ y && y < b)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq, Bool.and_eq_true]
          rintro ⟨hay1, hay2⟩
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hnil_a, hnil_ab, ih hs']

end V5

namespace V6
theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) :
    ys.filter (fun y => decide (y < b)) =
      ys.filter (fun y => decide (y < a)) ++ ys.filter (fun y => decide (a ≤ y && y < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
      have hs' := hs.tail
      by_cases hxa : x < a
      · have hxb : x < b := by omega
        simp [hxa, hxb, ih hs']
      · by_cases hxb : x < b
        · have hax : a ≤ x := by omega
          have hnila : xs.filter (fun y => decide (y < a)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hax, hnila, ih hs']
        · have hnila : xs.filter (fun y => decide (y < a)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          have hnilab : xs.filter (fun y => decide (a ≤ y && y < b)) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro y hy
            simp only [decide_eq_true_eq, Bool.and_eq_true]
            intro hay
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hnila, hnilab, ih hs']

end V6

namespace V7

end V7

namespace V8
theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) :
    ys.filter (fun x => decide (x < b)) =
      ys.filter (fun x => decide (x < a)) ++
        ys.filter (fun y => decide (a ≤ y) && decide (y < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
      have hs' := hs.tail
      by_cases hxa : x < a
      · have hxb : x < b := by omega
        simp [hxa, hxb, ih hs']
      · by_cases hxb : x < b
        · have hax : a ≤ x := by omega
          have hnil : xs.filter (fun y => decide (y < a)) = [] := by
            rw [List.filter_eq_nil_iff]
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hax, hnil, ih hs']
        · have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
            rw [List.filter_eq_nil_iff]
            intro y hy
            simp only [decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          have hnil_ab : xs.filter (fun y => decide (a ≤ y) && decide (y < b)) = [] := by
            rw [List.filter_eq_nil_iff]
            intro y hy
            simp only [Bool.and_eq_true, decide_eq_true_eq]
            have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
            omega
          simp [hxa, hxb, hnil_a, hnil_ab, ih hs']

end V8

namespace V9
theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    ys.filter (fun x => decide (x < b)) =
      ys.filter (fun x => decide (x < a)) ++
        ys.filter (fun x => (decide (a ≤ x) && decide (x < b))) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
    have hs' := hs.tail
    by_cases hxa : x < a
    · have hxb : x < b := by omega
      simp [hxa, hxb, ih hs']
    · by_cases hxb : x < b
      · have hax : a ≤ x := by omega
        have hnil : xs.filter (fun y => decide (y < a)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hax, hnil, ih hs']
      · have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        have hnil_ab : xs.filter (fun y => (decide (a ≤ y) && decide (y < b))) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq, Bool.and_eq_true]
          intro hay
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hnil_a, hnil_ab, ih hs']

end V9

namespace V10
theorem filter_lt_prefix_filter_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {a b : Nat} (hab : a ≤ b) :
    ys.filter (fun x => decide (x < b)) =
      ys.filter (fun x => decide (x < a)) ++
        ys.filter (fun x => decide (a ≤ x && x < b)) := by
  induction ys with
  | nil => simp
  | cons x xs ih =>
    have hs' := hs.tail
    by_cases hxa : x < a
    · have hxb : x < b := by omega
      simp [hxa, hxb, ih hs']
    · by_cases hxb : x < b
      · have hax : a ≤ x := by omega
        have hnil : xs.filter (fun y => decide (y < a)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hax, hnil, ih hs']
      · have hnil_a : xs.filter (fun y => decide (y < a)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          simp only [decide_eq_true_eq]
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        have hnil_ab : xs.filter (fun y => decide (a ≤ y && y < b)) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro y hy
          intro hp
          simp only [decide_eq_true_eq, Bool.and_eq_true] at hp
          have hxy : x ≤ y := List.rel_of_pairwise_cons hs hy
          omega
        simp [hxa, hxb, hnil_a, hnil_ab, ih hs']

end V10

end TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
