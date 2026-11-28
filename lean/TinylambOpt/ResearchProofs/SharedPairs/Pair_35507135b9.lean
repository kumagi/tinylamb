import TinylambOpt.ResearchGoals.Compression.TemporalText

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_35507135b9
open TinylambOpt.ResearchGoals.Compression.TemporalText

namespace V1
def lval : List Nat → Nat
  | [] => 0
  | d :: ds => d + 10 * lval ds

theorem digits_inj (fmt : List (Option Nat)) :
    ∀ s₁ s₂ ds, digits fmt s₁ = some ds → digits fmt s₂ = some ds → s₁ = s₂ := by
  induction fmt with
  | nil =>
      intro s₁ s₂ ds h₁ h₂
      cases s₁ <;> cases s₂ <;> simp [digits] at h₁ h₂ ⊢
  | cons f fmt ih =>
      intro s₁ s₂ ds h₁ h₂
      cases s₁ with
      | nil => simp [digits] at h₁
      | cons b₁ bs₁ =>
          cases s₂ with
          | nil => simp [digits] at h₂
          | cons b₂ bs₂ =>
              cases f with
              | none =>
                  simp [digits] at h₁ h₂
                  rcases h₁ with ⟨hb₁, ds₁, hd₁, heq₁⟩
                  rcases h₂ with ⟨hb₂, ds₂, hd₂, heq₂⟩
                  have hhead : b₁ - 48 = b₂ - 48 := by
                    have := congrArg List.head? (heq₁.trans heq₂.symm)
                    simpa using this
                  have htail : ds₁ = ds₂ := by
                    have := congrArg List.tail? (heq₁.trans heq₂.symm)
                    simpa using this
                  have hb : b₁ = b₂ := by omega
                  rw [hb, ih bs₁ bs₂ ds₁ hd₁ (by simpa [htail] using hd₂)]
              | some t =>
                  simp [digits] at h₁ h₂
                  rcases h₁ with ⟨hb₁, hd₁⟩
                  rcases h₂ with ⟨hb₂, hd₂⟩
                  rw [← hb₁, ← hb₂]
                  rw [ih bs₁ bs₂ ds hd₁ hd₂]

theorem digits_paint (fmt : List (Option Nat)) (ds : List Nat)
    (hlen : ds.length = (fmt.filter (fun x => x.isNone)).length)
    (hlt : ∀ d ∈ ds, d < 10) : digits fmt (paint fmt ds) = some ds := by
  induction fmt generalizing ds with
  | nil =>
      have hdnil : ds = [] := List.eq_nil_of_length_eq_zero (by simpa using hlen)
      subst ds
      rfl
  | cons f fmt ih =>
      cases f with
      | none =>
          cases ds with
          | nil => simp at hlen
          | cons d ds' =>
              have ih' : digits fmt (paint fmt ds') = some ds' := by
                apply ih ds'
                · simpa using hlen
                · intro x hx; exact hlt x (by simp [hx])
              simp [digits, paint, ih']
              have hdlt := hlt d (by simp)
              omega
      | some t =>
          simp [digits, paint]
          apply ih ds
          · simpa using hlen
          · exact hlt

theorem valueAux_eq (ds : List Nat) (acc : Nat) :
    ds.foldl (fun n d => 10 * n + d) acc = acc * 10 ^ ds.length + value ds := by
  induction ds generalizing acc with
  | nil =>
      change acc = acc * 1 + 0
      omega
  | cons d ds ih =>
      rw [List.foldl_cons]
      unfold value
      rw [List.foldl_cons]
      change ds.foldl (fun n x => 10 * n + x) (10 * acc + d) =
        acc * 10 ^ (ds.length + 1) + ds.foldl (fun n x => 10 * n + x) (10 * 0 + d)
      simp only [Nat.mul_zero, Nat.zero_add]
      rw [ih (10 * acc + d), ih d]
      rw [Nat.pow_succ']
      simp only [Nat.add_mul, Nat.mul_assoc]
      ac_rfl

theorem value_cons (d : Nat) (ds : List Nat) :
    value (d :: ds) = d * 10 ^ ds.length + value ds := by
  change ds.foldl (fun n d => 10 * n + d) (10 * 0 + d) = d * 10 ^ ds.length + value ds
  simp only [Nat.mul_zero, Nat.zero_add]
  rw [valueAux_eq]

theorem value_lt_pow (ds : List Nat) (hlt : ∀ d ∈ ds, d < 10) :
    value ds < 10 ^ ds.length := by
  induction ds with
  | nil => simp [value]
  | cons d ds ih =>
      have hd : d < 10 := hlt d (by simp)
      have hi := ih (fun x hx => hlt x (by simp [hx]))
      rw [value_cons]
      calc
        d * 10 ^ ds.length + value ds < d * 10 ^ ds.length + 10 ^ ds.length :=
          Nat.add_lt_add_left hi _
        _ = (d + 1) * 10 ^ ds.length := by rw [Nat.succ_mul]
        _ ≤ 10 * 10 ^ ds.length := Nat.mul_le_mul_right _ (Nat.succ_le_of_lt hd)
        _ = 10 ^ (ds.length + 1) := by rw [Nat.pow_succ']

theorem lval_append_singleton (l : List Nat) (x : Nat) :
    lval (l ++ [x]) = lval l + 10 ^ l.length * x := by
  induction l with
  | nil => simp [lval]
  | cons a as ih =>
      simp only [List.cons_append, lval, List.length_cons, ih]
      rw [Nat.mul_add, Nat.pow_succ']
      ac_rfl

theorem value_rev (ds : List Nat) : value ds = lval ds.reverse := by
  induction ds with
  | nil => rfl
  | cons d ds ih =>
      rw [value_cons, ih]
      rw [List.reverse_cons]
      rw [lval_append_singleton]
      simp only [List.length_reverse]
      ac_rfl

theorem lval_digits_lt (v n : Nat) :
    lval ((List.range n).map (fun i => v / 10 ^ i % 10)) = v % 10 ^ n := by
  induction n with
  | zero => simp [lval, Nat.mod_one]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.map_singleton, lval_append_singleton, ih]
      simp only [List.length_map, List.length_range]
      rw [Nat.pow_succ']
      let p := 10 ^ n
      let d := v / p % 10
      let q := v / p / 10
      have hp : 0 < p := Nat.pow_pos (by decide : 0 < 10)
      have hr : v % p < p := Nat.mod_lt _ hp
      have hdlt : d < 10 := Nat.mod_lt _ (by decide : 0 < 10)
      have hlt : v % p + p * d < 10 * p := by
        have hdle : d ≤ 9 := by omega
        have hpdle : p * d ≤ p * 9 := Nat.mul_le_mul_left p hdle
        calc
          v % p + p * d < p + p * 9 := Nat.add_lt_add_of_lt_of_le hr hpdle
          _ = 10 * p := by
            rw [Nat.mul_comm p 9, Nat.add_comm, ← Nat.succ_mul]
      have hv1 : v = v % p + p * (v / p) := (Nat.mod_add_div v p).symm
      have hv2 : v / p = d + 10 * q := by
        dsimp [d, q]
        exact (Nat.mod_add_div (v / p) 10).symm
      have hrewrite : v = (v % p + p * d) + (10 * p) * q := by
        calc
          v = v % p + p * (v / p) := hv1
          _ = v % p + p * (d + 10 * q) := by rw [hv2]
          _ = (v % p + p * d) + (10 * p) * q := by
            rw [Nat.mul_add]
            ac_rfl
      calc
        v % p + p * d = (v % p + p * d) % (10 * p) := (Nat.mod_eq_of_lt hlt).symm
        _ = ((v % p + p * d) + (10 * p) * q) % (10 * p) := by
          rw [Nat.add_mul_mod_self_left]
        _ = v % (10 * p) := by rw [← hrewrite]

theorem value_decDigits (v : Nat) (hv : v < 10 ^ 14) :
    value ((List.range 14).reverse.map (fun i => v / 10 ^ i % 10)) = v := by
  rw [value_rev]
  have hrev : ((List.range 14).reverse.map (fun i => v / 10 ^ i % 10)).reverse =
      (List.range 14).map (fun i => v / 10 ^ i % 10) := by
    rw [List.map_reverse, List.reverse_reverse]
  rw [hrev, lval_digits_lt]
  exact Nat.mod_eq_of_lt hv

theorem lval_digit (l : List Nat) (hlt : ∀ d ∈ l, d < 10) :
    ∀ i, i < l.length → lval l / 10 ^ i % 10 = l[i]?.getD 0 := by
  induction l with
  | nil => simp
  | cons d rest ih =>
      intro i hi
      cases i with
      | zero =>
          simp only [lval, List.getElem?_cons_zero, Option.getD_some, Nat.pow_zero, Nat.div_one]
          rw [Nat.add_mul_mod_self_left]
          exact Nat.mod_eq_of_lt (hlt d (by simp))
      | succ i =>
          have hi' : i < rest.length := by simpa using hi
          have hd : d < 10 := hlt d (by simp)
          have hdiv10 : (d + 10 * lval rest) / 10 = lval rest := by
            rw [Nat.mul_comm 10 (lval rest)]
            rw [Nat.add_mul_div_right _ _ (by decide : 0 < 10)]
            rw [Nat.div_eq_of_lt hd]
            omega
          rw [Nat.pow_succ']
          rw [← Nat.div_div_eq_div_mul]
          change ((d + 10 * lval rest) / 10) / 10 ^ i % 10 = (d :: rest)[i + 1]?.getD 0
          rw [hdiv10]
          simpa [List.getElem?_cons_succ] using
            ih (fun x hx => hlt x (by simp [hx])) i hi'

theorem map_range_getD (l : List Nat) :
    (List.range l.length).map (fun i => l[i]?.getD 0) = l := by
  induction l with
  | nil => rfl
  | cons a as ih =>
      rw [List.length_cons, List.range_succ_eq_map, List.map_cons, List.map_map]
      simp only [List.getElem?_cons_zero, Option.getD_some, List.cons.injEq]
      constructor
      · trivial
      · have hmap :
            List.map ((fun i => (a :: as)[i]?.getD 0) ∘ Nat.succ) (List.range as.length) =
              List.map (fun i => as[i]?.getD 0) (List.range as.length) := by
            apply List.map_congr_left
            intro i hi
            simp only [Function.comp_apply, List.getElem?_cons_succ]
        rw [hmap, ih]

theorem value_digits (ds : List Nat) (hlt : ∀ d ∈ ds, d < 10) :
    ((List.range ds.length).reverse.map (fun i => value ds / 10 ^ i % 10)) = ds := by
  let l := ds.reverse
  have hl : ∀ d ∈ l, d < 10 := by
    intro d hd
    exact hlt d (by simpa [l] using hd)
  calc
    (List.range ds.length).reverse.map (fun i => value ds / 10 ^ i % 10)
        = (List.range l.length).reverse.map (fun i => lval l / 10 ^ i % 10) := by
            simp only [l, List.length_reverse]
            congr 2
            funext i
            rw [value_rev]
    _ = (List.range l.length).reverse.map (fun i => l[i]?.getD 0) := by
            apply List.map_congr_left
            intro i hi
            have hiR : i ∈ List.range l.length := by simpa using (List.mem_reverse.mp hi)
            exact lval_digit l hl i (List.mem_range.mp hiR)
    _ = ((List.range l.length).map (fun i => l[i]?.getD 0)).reverse := by
            rw [List.map_reverse]
    _ = l.reverse := by rw [map_range_getD]
    _ = ds := by simp [l]

theorem mapM_length {α β : Type} (f : α → Option β) :
    ∀ (l : List α) (vs : List β), l.mapM f = some vs → vs.length = l.length := by
  intro l
  induction l with
  | nil =>
      intro vs h
      simp at h
      subst vs
      rfl
  | cons a as ih =>
      intro vs h
      simp only [List.mapM_cons] at h
      cases hf : f a with
      | none => simp [hf] at h
      | some x =>
          cases hm : as.mapM f with
          | none => simp [hf, hm] at h
          | some xs =>
              simp [hf, hm] at h
              subst vs
              simp [ih xs hm]

theorem mapM_get {α β : Type} (f : α → Option β) :
    ∀ (l : List α) (vs : List β), l.mapM f = some vs →
      ∀ i : Nat, (l[i]?).map f = (vs[i]?).map some := by
  intro l
  induction l with
  | nil =>
      intro vs h i
      simp at h
      subst vs
      simp
  | cons a as ih =>
      intro vs h i
      simp only [List.mapM_cons] at h
      cases hf : f a with
      | none => simp [hf] at h
      | some x =>
          cases hm : as.mapM f with
          | none => simp [hf, hm] at h
          | some xs =>
              simp [hf, hm] at h
              subst vs
              cases i with
              | zero => simp [hf]
              | succ i => simpa [List.getElem?_cons_succ] using ih xs hm i

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_35507135b9
