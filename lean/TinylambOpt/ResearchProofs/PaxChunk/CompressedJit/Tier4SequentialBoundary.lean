import Std.Tactic.BVDecide
import TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier4SequentialBoundary

/-!
# Proofs for `PaxChunk.CompressedJit.Tier4SequentialBoundary` (14 Schemes + 1 Barrier)

Machine-checked proofs (zero `sorry`) of all 15 Tier-4 compressed-run JIT goals in
`TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier4SequentialBoundary`, covering
both the sequential/variable-bit impossibility barriers and the exact salvageable
non-decode sub-operations.
-/

namespace TinylambOpt.ResearchProofs.PaxChunk.CompressedJit.Tier4SequentialBoundary

open TinylambOpt.ResearchGoals.PaxChunk.NullAndMaskSemantics
open TinylambOpt.ResearchGoals.PaxChunk.FloatBitOrderAndJoinProbe
open TinylambOpt.ResearchGoals.PaxChunk.Schemes.Varchar
open TinylambOpt.ResearchGoals.PaxChunk.CompressedJit.Tier4SequentialBoundary

/-! ## Shared Helper Lemmas -/

private theorem xor_tz_roundtrip (prev cur : BitVec 64) (tz : Nat)
    (hzero : ∀ b : Nat, b < tz → (prev ^^^ cur).getLsbD b = false) :
    prev ^^^ (((prev ^^^ cur) >>> tz) <<< tz) = cur := by
  apply BitVec.eq_of_getLsbD_eq
  intro b hb
  rw [BitVec.getLsbD_xor, BitVec.getLsbD_shiftLeft]
  by_cases hlt : b < tz
  · have hzero' := hzero b hlt
    rw [BitVec.getLsbD_xor] at hzero'
    simp only [hlt, decide_true, Bool.not_true]
    cases hp : prev.getLsbD b <;> cases hc : cur.getLsbD b <;> simp_all
  · have hge : tz ≤ b := by omega
    simp only [hlt, decide_false, Bool.not_false, Bool.true_and, hb, decide_true,
               BitVec.getLsbD_ushiftRight, show tz + (b - tz) = b by omega, BitVec.getLsbD_xor]
    cases prev.getLsbD b <;> cases cur.getLsbD b <;> rfl

private theorem downward_closed_prefix (P : Nat → Bool) (n : Nat)
    (hdown : ∀ i j : Nat, i ≤ j → j < n → P j = true → P i = true) :
    ∃ k : Nat, k ≤ n ∧ ∀ i : Nat, i < n → P i = decide (i < k) := by
  induction n with
  | zero => exact ⟨0, Nat.le_refl 0, fun i hi => by omega⟩
  | succ m ih =>
    by_cases hPm : P m = true
    · refine ⟨m + 1, Nat.le_refl _, fun i hi => ?_⟩
      have hPi : P i = true := hdown i m (by omega) (by omega) hPm
      simp [hPi, hi]
    · have hPmF : P m = false := by cases h : P m <;> simp_all
      have hdown' : ∀ i j : Nat, i ≤ j → j < m → P j = true → P i = true :=
        fun i j hij hjm hPj => hdown i j hij (by omega) hPj
      rcases ih hdown' with ⟨k, hkm, hk⟩
      refine ⟨k, by omega, fun i hi => ?_⟩
      by_cases him : i < m
      · exact hk i him
      · have hEq : i = m := by omega
        subst hEq
        have hnot : ¬(i < k) := by omega
        simp [hPmF, hnot]

private theorem xorChain_foldl_acc (xs : List (BitVec 64)) (acc : List (BitVec 64)) (cur : BitVec 64) :
    (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
      let nxt := st.2 ^^^ x
      (st.1 ++ [nxt], nxt)) (acc, cur)).1 =
    acc ++ (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
      let nxt := st.2 ^^^ x
      (st.1 ++ [nxt], nxt)) ([], cur)).1 := by
  induction xs generalizing acc cur with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, List.nil_append]
    rw [ih (acc ++ [cur ^^^ x]) (cur ^^^ x), ih [cur ^^^ x] (cur ^^^ x), List.append_assoc]

private theorem xorChain_foldl_snd (xs : List (BitVec 64)) (acc : List (BitVec 64)) (cur : BitVec 64) :
    (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
      let nxt := st.2 ^^^ x
      (st.1 ++ [nxt], nxt)) (acc, cur)).2 =
    xs.foldl (fun a x => a ^^^ x) cur := by
  induction xs generalizing acc cur with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.foldl_cons]
    exact ih (acc ++ [cur ^^^ x]) (cur ^^^ x)

private theorem xorChain_len (xs : List (BitVec 64)) (acc : List (BitVec 64)) (cur : BitVec 64) :
    (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
      let nxt := st.2 ^^^ x
      (st.1 ++ [nxt], nxt)) (acc, cur)).1.length = acc.length + xs.length := by
  induction xs generalizing acc cur with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, List.length_cons]
    rw [ih, List.length_append, List.length_singleton]
    omega

private theorem formatFixedDigits_length (w v : Nat) :
    (formatFixedDigits w v).length = w := by
  simp [formatFixedDigits]

private theorem digits_eq_of_mod_ten (w a b : Nat) (ha : a < 10 ^ w) (hb : b < 10 ^ w)
    (hdig : ∀ k : Nat, k < w → (a / 10 ^ k) % 10 = (b / 10 ^ k) % 10) :
    a = b := by
  induction w generalizing a b with
  | zero =>
    simp only [Nat.pow_zero] at ha hb
    omega
  | succ m ih =>
    have h0 : a % 10 = b % 10 := by
      have := hdig 0 (Nat.zero_lt_succ m)
      simpa using this
    have ha' : a / 10 < 10 ^ m := by
      have : 10 ^ (m + 1) = 10 ^ m * 10 := Nat.pow_succ 10 m
      exact Nat.div_lt_of_lt_mul (by omega)
    have hb' : b / 10 < 10 ^ m := by
      have : 10 ^ (m + 1) = 10 ^ m * 10 := Nat.pow_succ 10 m
      exact Nat.div_lt_of_lt_mul (by omega)
    have hdiv_eq : a / 10 = b / 10 := by
      apply ih (a / 10) (b / 10) ha' hb'
      intro k hk
      have hpow : 10 ^ (k + 1) = 10 * 10 ^ k := by
        rw [Nat.pow_succ, Nat.mul_comm]
      have h1 : (a / 10) / 10 ^ k = a / 10 ^ (k + 1) := by
        rw [Nat.div_div_eq_div_mul, hpow]
      have h2 : (b / 10) / 10 ^ k = b / 10 ^ (k + 1) := by
        rw [Nat.div_div_eq_div_mul, hpow]
      rw [h1, h2]
      exact hdig (k + 1) (by omega)
    have hda := Nat.div_add_mod a 10
    have hdb := Nat.div_add_mod b 10
    omega

private theorem formatFixedDigits_inj (w a b : Nat) (ha : a < 10 ^ w) (hb : b < 10 ^ w)
    (heq : formatFixedDigits w a = formatFixedDigits w b) : a = b := by
  apply digits_eq_of_mod_ten w a b ha hb
  intro k hk
  have hidx : w - 1 - k < w := by omega
  have hget : (formatFixedDigits w a)[w - 1 - k]'(by simp [formatFixedDigits_length, hidx]) =
      (formatFixedDigits w b)[w - 1 - k]'(by simp [formatFixedDigits_length, hidx]) := by
    simp [heq]
  simp only [formatFixedDigits, List.getElem_map, List.getElem_reverse, List.length_range,
             List.getElem_range] at hget
  have hsub : w - 1 - (w - 1 - k) = k := by omega
  rw [hsub] at hget
  have htoNat := congrArg UInt8.toNat hget
  have ha10 : (a / 10 ^ k) % 10 < 10 := Nat.mod_lt _ (by decide)
  have hb10 : (b / 10 ^ k) % 10 < 10 := Nat.mod_lt _ (by decide)
  simp only [UInt8.toNat, UInt8.ofNat, BitVec.toNat_ofNat] at htoNat
  rw [Nat.mod_eq_of_lt (show 48 + (a / 10 ^ k) % 10 < 2 ^ 8 by omega),
      Nat.mod_eq_of_lt (show 48 + (b / 10 ^ k) % 10 < 2 ^ 8 by omega)] at htoNat
  omega

private theorem renderTemplate_foldl_eq (lits : List (List UInt8)) (segsA segsB : List (Nat × Nat))
    (m : Nat) (acc : List UInt8)
    (hlen : ∀ k : Nat, k < m → (segsA[k]?.getD (0, 0)).1 = (segsB[k]?.getD (0, 0)).1)
    (heq :
      (List.range m).foldl
        (fun a k =>
          let sw := segsA[k]?.getD (0, 0)
          a ++ formatFixedDigits sw.1 sw.2 ++ (lits[k + 1]?.getD [])) acc =
      (List.range m).foldl
        (fun a k =>
          let sw := segsB[k]?.getD (0, 0)
          a ++ formatFixedDigits sw.1 sw.2 ++ (lits[k + 1]?.getD [])) acc) :
    ∀ k : Nat, k < m →
      formatFixedDigits (segsA[k]?.getD (0, 0)).1 (segsA[k]?.getD (0, 0)).2 =
      formatFixedDigits (segsB[k]?.getD (0, 0)).1 (segsB[k]?.getD (0, 0)).2 := by
  induction m with
  | zero => intro k hk; omega
  | succ n ih =>
    rw [List.range_succ, List.foldl_append, List.foldl_append,
        List.foldl_cons, List.foldl_nil, List.foldl_cons, List.foldl_nil] at heq
    have hfold_len : ∀ (xs : List Nat) (s1 s2 : List (Nat × Nat)) (a : List UInt8),
        (∀ j ∈ xs, (s1[j]?.getD (0, 0)).1 = (s2[j]?.getD (0, 0)).1) →
        (xs.foldl (fun p k => let sw := s1[k]?.getD (0, 0); p ++ formatFixedDigits sw.1 sw.2 ++ (lits[k + 1]?.getD [])) a).length =
        (xs.foldl (fun p k => let sw := s2[k]?.getD (0, 0); p ++ formatFixedDigits sw.1 sw.2 ++ (lits[k + 1]?.getD [])) a).length := by
      intro xs s1 s2 a hxs
      induction xs generalizing a with
      | nil => rfl
      | cons j js ihj =>
        simp only [List.foldl_cons]
        have hj : (s1[j]?.getD (0, 0)).1 = (s2[j]?.getD (0, 0)).1 := hxs j (by simp)
        have hlen_step : ∀ (ys : List Nat) (s : List (Nat × Nat)) (p : List UInt8),
            (ys.foldl (fun q k => let sw := s[k]?.getD (0, 0); q ++ formatFixedDigits sw.1 sw.2 ++ (lits[k + 1]?.getD [])) p).length =
            p.length + ys.foldl (fun q k => q + (s[k]?.getD (0, 0)).1 + (lits[k + 1]?.getD []).length) 0 := by
          intro ys s
          induction ys with
          | nil => intro p; simp
          | cons y ys' ihy =>
            intro p
            simp only [List.foldl_cons, Nat.zero_add]
            rw [ihy, List.length_append, List.length_append, formatFixedDigits_length]
            have hadd : ∀ (zs : List Nat) (init : Nat),
                zs.foldl (fun q k => q + (s[k]?.getD (0, 0)).1 + (lits[k + 1]?.getD []).length) init =
                init + zs.foldl (fun q k => q + (s[k]?.getD (0, 0)).1 + (lits[k + 1]?.getD []).length) 0 := by
              intro zs
              induction zs with
              | nil => intro init; simp
              | cons z zs' ihz =>
                intro init
                simp only [List.foldl_cons, Nat.zero_add]
                rw [ihz, ihz ((s[z]?.getD (0, 0)).1 + (lits[z + 1]?.getD []).length)]
                omega
            rw [hadd ys' ((s[y]?.getD (0, 0)).1 + (lits[y + 1]?.getD []).length)]
            omega
        rw [hlen_step, hlen_step, List.length_append, List.length_append, List.length_append,
            List.length_append, formatFixedDigits_length, formatFixedDigits_length, hj]
        have hsum_eq : ∀ (ys : List Nat) (init : Nat),
            (∀ y ∈ ys, (s1[y]?.getD (0, 0)).1 = (s2[y]?.getD (0, 0)).1) →
            ys.foldl (fun q k => q + (s1[k]?.getD (0, 0)).1 + (lits[k + 1]?.getD []).length) init =
            ys.foldl (fun q k => q + (s2[k]?.getD (0, 0)).1 + (lits[k + 1]?.getD []).length) init := by
          intro ys
          induction ys with
          | nil => intro init _; rfl
          | cons y ys' ihy =>
            intro init hys
            simp only [List.foldl_cons, hys y (by simp)]
            exact ihy _ (fun z hz => hys z (by simp [hz]))
        rw [hsum_eq js 0 (fun z hz => hxs z (by simp [hz]))]
    have hpre_len := hfold_len (List.range n) segsA segsB acc
      (fun j hj => hlen j (by have := List.mem_range.mp hj; omega))
    have heq1 := List.append_inj_left' heq rfl
    have hpre_eq := List.append_inj_left heq1 hpre_len
    have hlast_eq := List.append_inj_right heq1 hpre_len
    intro k hk
    by_cases hkn : k < n
    · exact ih (fun j hj => hlen j (by omega)) hpre_eq k hkn
    · have hkeq : k = n := by omega
      subst hkeq
      exact hlast_eq

/-! ## Proofs of the 15 Tier-4 Goals -/

/-- ✅ Proof of `T4_VariableBitOffsetBlocksFixedStrideSimd.Goal` (Foundational Barrier). -/
theorem t4_variable_bit_offset_blocks_fixed_stride_simd :
    T4_VariableBitOffsetBlocksFixedStrideSimd.Goal :=
  ⟨[1, 1], [2, 1], rfl, rfl, by decide⟩

/-- ✅ Proof of `T4_Gorilla_StateDependencyAndDecodeHandoff.Goal` (Scheme 14: `kGorilla`). -/
theorem t4_gorilla_state_dependency_and_decode_handoff :
    T4_Gorilla_StateDependencyAndDecodeHandoff.Goal := by
  intro prev cur tz pred isNull _ hzero
  dsimp only
  rw [xor_tz_roundtrip prev cur tz hzero]

/-- ✅ Proof of `T4_Fsst_NonCanonicalEncodingBlocksCodeEquality.Goal` (Scheme 15: `kFsst`). -/
theorem t4_fsst_non_canonical_encoding_blocks_code_equality :
    T4_Fsst_NonCanonicalEncodingBlocksCodeEquality.Goal :=
  ⟨[[1, 2]], [.sym 1], [.lit 1, .lit 2], by decide, rfl⟩

/-- ✅ Proof of `T4_DdRice_UnaryQuotientVariableWidthHandoff.Goal` (Scheme 17: `kDdRice`). -/
theorem t4_ddrice_unary_quotient_variable_width_handoff :
    T4_DdRice_UnaryQuotientVariableWidthHandoff.Goal :=
  ⟨2, 0, 5, rfl, rfl, rfl, by decide⟩

/-- ✅ Proof of `T4_Chimp_ThreeModeVariableWidthHandoff.Goal` (Scheme 18: `kChimp`). -/
theorem t4_chimp_three_mode_variable_width_handoff :
    T4_Chimp_ThreeModeVariableWidthHandoff.Goal := by
  intro m hm _
  omega

/-- ✅ Proof of `T4_FrontCode_SortedBisectSalvageAndUnsortedFallback.Goal` (Scheme 21: `kFrontCode`). -/
theorem t4_frontcode_sorted_bisect_salvage_and_unsorted_fallback :
    T4_FrontCode_SortedBisectSalvageAndUnsortedFallback.Goal := by
  intro strs lo hi hmono
  by_cases hle : lo ≤ hi
  · rcases downward_closed_prefix (fun i => decide (strs[i]?.getD "" < lo)) strs.length
      (fun i j hij hjn hPj => by
        have hfj : strs[j]?.getD "" < lo := of_decide_eq_true hPj
        have hfi : strs[i]?.getD "" ≤ strs[j]?.getD "" := hmono i j hij hjn
        exact decide_eq_true (Std.lt_of_le_of_lt hfi hfj)) with ⟨rLo, hrLoN, hrLo⟩
    rcases downward_closed_prefix (fun i => decide (strs[i]?.getD "" ≤ hi)) strs.length
      (fun i j hij hjn hPj => by
        have hfj : strs[j]?.getD "" ≤ hi := of_decide_eq_true hPj
        have hfi : strs[i]?.getD "" ≤ strs[j]?.getD "" := hmono i j hij hjn
        exact decide_eq_true (Std.le_trans hfi hfj)) with ⟨rHi, hrHiN, hrHi⟩
    have hrLoLeHi : rLo ≤ rHi := by
      by_cases h : rLo ≤ rHi
      · exact h
      · exfalso
        have hlt : rHi < rLo := by omega
        have h1 : strs[rHi]?.getD "" < lo :=
          of_decide_eq_true (by rw [hrLo rHi (by omega)]; exact decide_eq_true hlt)
        have h2 : ¬(strs[rHi]?.getD "" ≤ hi) :=
          of_decide_eq_false (by rw [hrHi rHi (by omega)]; exact decide_eq_false (by omega))
        exact h2 (Std.le_trans (Std.le_of_lt h1) hle)
    refine ⟨rLo, rHi, hrLoLeHi, hrHiN, fun i hin => ?_⟩
    have h1 := hrLo i hin
    have h2 := hrHi i hin
    by_cases hlt : i < rLo
    · have hfl : strs[i]?.getD "" < lo :=
        of_decide_eq_true (by rw [h1]; exact decide_eq_true hlt)
      have hL : ¬(lo ≤ strs[i]?.getD "" ∧ strs[i]?.getD "" ≤ hi) :=
        fun ⟨hlo, _⟩ => Std.lt_irrefl (Std.lt_of_le_of_lt hlo hfl)
      have hR : ¬(rLo ≤ i ∧ i < rHi) := by omega
      simp [hL, hR]
    · have hfl : ¬(strs[i]?.getD "" < lo) :=
        of_decide_eq_false (by rw [h1]; exact decide_eq_false hlt)
      have hge : lo ≤ strs[i]?.getD "" := Std.not_lt.mp hfl
      by_cases hhi : i < rHi
      · have hfh : strs[i]?.getD "" ≤ hi :=
          of_decide_eq_true (by rw [h2]; exact decide_eq_true hhi)
        have hL : lo ≤ strs[i]?.getD "" ∧ strs[i]?.getD "" ≤ hi := ⟨hge, hfh⟩
        have hR : rLo ≤ i ∧ i < rHi := by omega
        simp [hL, hR]
      · have hfh : ¬(strs[i]?.getD "" ≤ hi) :=
          of_decide_eq_false (by rw [h2]; exact decide_eq_false hhi)
        have hL : ¬(lo ≤ strs[i]?.getD "" ∧ strs[i]?.getD "" ≤ hi) := fun ⟨_, h⟩ => hfh h
        have hR : ¬(rLo ≤ i ∧ i < rHi) := by omega
        simp [hL, hR]
  · refine ⟨0, 0, Nat.le_refl 0, Nat.zero_le _, fun i _ => ?_⟩
    have hL : ¬(lo ≤ strs[i]?.getD "" ∧ strs[i]?.getD "" ≤ hi) :=
      fun ⟨h1, h2⟩ => hle (Std.le_trans h1 h2)
    simp [hL]

/-- ✅ Proof of `T4_AnsFor_SequentialStateMachineCheckpointHandoff.Goal` (Scheme 29: `kAnsFor`). -/
theorem t4_ansfor_sequential_state_machine_checkpoint_handoff :
    T4_AnsFor_SequentialStateMachineCheckpointHandoff.Goal := by
  intro prec f cdf x
  dsimp only
  intro hf hcdf
  let M := 2 ^ prec
  have hM : 0 < M := Nat.two_pow_pos prec
  have hrem_lt : cdf + x % f < M := by
    have := Nat.mod_lt x hf
    omega
  have hrew : (x / f) * M + cdf + x % f = (cdf + x % f) + (x / f) * M := by omega
  change (((x / f) * M + cdf + x % f) / M) * f + (((x / f) * M + cdf + x % f) % M - cdf) = x
  rw [hrew]
  have hdiv : ((cdf + x % f) + (x / f) * M) / M = x / f := by
    rw [Nat.add_mul_div_right _ _ hM, Nat.div_eq_of_lt hrem_lt, Nat.zero_add]
  have hmod : ((cdf + x % f) + (x / f) * M) % M = cdf + x % f := by
    rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hrem_lt]
  rw [hdiv, hmod, Nat.add_sub_cancel_left]
  have := Nat.div_add_mod x f
  rw [Nat.mul_comm] at this
  exact this

/-- ✅ Proof of `T4_GorillaC_Block128ResetEnablesParallelHandoff.Goal` (Scheme 32: `kGorillaC`). -/
theorem t4_gorillac_block128_reset_enables_parallel_handoff :
    T4_GorillaC_Block128ResetEnablesParallelHandoff.Goal := by
  intro first x0 x1
  dsimp only
  rw [List.foldl_append]
  let st0 := x0.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
    let nxt := st.2 ^^^ x
    (st.1 ++ [nxt], nxt)) ([first], first)
  have hsnd : st0.2 = x0.foldl (fun acc x => acc ^^^ x) first := xorChain_foldl_snd x0 [first] first
  have hlen : st0.1.length = x0.length + 1 := by
    dsimp only [st0]
    rw [xorChain_len]
    simp only [List.length_singleton]
    omega
  have hlast : st0.1.drop x0.length = [st0.2] := by
    clear hlen hsnd
    suffices ∀ (xs : List (BitVec 64)) (acc : List (BitVec 64)) (cur : BitVec 64),
        (xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
          let nxt := st.2 ^^^ x
          (st.1 ++ [nxt], nxt)) (acc ++ [cur], cur)).1.drop (acc.length + xs.length) =
        [(xs.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
          let nxt := st.2 ^^^ x
          (st.1 ++ [nxt], nxt)) (acc ++ [cur], cur)).2] by
      simpa [st0] using this x0 [] first
    intro xs
    induction xs with
    | nil => intro acc cur; simp
    | cons x xs ih =>
      intro acc cur
      simp only [List.foldl_cons, List.length_cons]
      have h := ih (acc ++ [cur]) (cur ^^^ x)
      simp only [List.length_append, List.length_singleton] at h
      have hidx : acc.length + (xs.length + 1) = acc.length + 1 + xs.length := by omega
      rw [hidx]
      exact h
  change (x1.foldl (fun (st : List (BitVec 64) × BitVec 64) x =>
    let nxt := st.2 ^^^ x
    (st.1 ++ [nxt], nxt)) st0).1.drop x0.length = _
  rw [xorChain_foldl_acc x1 st0.1 st0.2,
      xorChain_foldl_acc x1 [x0.foldl (fun acc x => acc ^^^ x) first] (x0.foldl (fun acc x => acc ^^^ x) first),
      List.drop_append_of_le_length (by omega), hlast, hsnd]

/-- ✅ Proof of `T4_ChimpC_ForcedMode11IsolatesBlocks.Goal` (Scheme 33: `kChimpC`). -/
theorem t4_chimpc_forced_mode11_isolates_blocks : T4_ChimpC_ForcedMode11IsolatesBlocks.Goal := by
  intro ck cur tz _ hzero
  exact xor_tz_roundtrip ck cur tz hzero

/-- ✅ Proof of `T4_Chimp128_RingBufferRecurrenceHandoff.Goal` (Scheme 43: `kChimp128`). -/
theorem t4_chimp128_ring_buffer_recurrence_handoff :
    T4_Chimp128_RingBufferRecurrenceHandoff.Goal := by
  intro idx lag _ _
  exact Nat.mod_lt _ (by decide)

/-- ✅ Proof of `T4_AlpRdTans_TansLeftPrefixHandoff.Goal` (Scheme 44: `kAlpRdTans`). -/
theorem t4_alprdtans_tans_left_prefix_handoff : T4_AlpRdTans_TansLeftPrefixHandoff.Goal := by
  intro v s hs
  dsimp only
  apply BitVec.eq_of_getLsbD_eq
  intro b hb
  rw [BitVec.getLsbD_or, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_and, BitVec.getLsbD_ofNat]
  simp only [hb, decide_true, Bool.true_and, Nat.testBit_two_pow_sub_one]
  by_cases hlt : b < 64 - s
  · simp [hlt]
  · have hge : 64 - s ≤ b := by omega
    simp only [hlt, decide_false, Bool.not_false, Bool.true_and, Bool.and_false, Bool.or_false,
               BitVec.getLsbD_ushiftRight, show (64 - s) + (b - (64 - s)) = b by omega]

/-- ✅ Proof of `T4_Patas_ByteAlignedRingRecurrenceHandoff.Goal` (Scheme 45: `kPatas`). -/
theorem t4_patas_byte_aligned_ring_recurrence_handoff :
    T4_Patas_ByteAlignedRingRecurrenceHandoff.Goal := by
  intro ref cur tzBytes _ hzero
  exact xor_tz_roundtrip ref cur (8 * tzBytes) hzero

/-- ✅ Proof of `T4_HuffDict_ZeroBitstreamAggregateSalvage.Goal` (Scheme 51: `kHuffDict`). -/
theorem t4_huffdict_zero_bitstream_aggregate_salvage :
    T4_HuffDict_ZeroBitstreamAggregateSalvage.Goal := by
  intro dict codes pred hcodes
  dsimp only
  induction codes with
  | nil =>
    simp only [List.map_nil, List.filter_nil, List.length_nil]
    suffices ∀ (xs : List Nat),
        xs.foldl (fun acc c => if pred (dict[c]?.getD 0) then acc + 0 else acc) 0 = 0 from
      this (List.range dict.length)
    intro xs
    induction xs with
    | nil => rfl
    | cons x xs ih =>
      rw [List.foldl_cons]
      cases pred (dict[x]?.getD 0) <;> simpa using ih
  | cons x xs ih =>
    have hx : x < dict.length := hcodes x (by simp)
    have hxs : ∀ c ∈ xs, c < dict.length := fun c hc => hcodes c (by simp [hc])
    rw [List.map_cons, List.filter_cons]
    have hstep : ∀ (cs : List Nat) (init : Nat),
        cs.Nodup →
        cs.foldl (fun acc c => if pred (dict[c]?.getD 0) then
          acc + ((x :: xs).filter (fun y => y == c)).length else acc) init =
        cs.foldl (fun acc c => if pred (dict[c]?.getD 0) then
          acc + (xs.filter (fun y => y == c)).length else acc) init +
        (if x ∈ cs ∧ pred (dict[x]?.getD 0) = true then 1 else 0) := by
      intro cs
      induction cs with
      | nil => intro init _; simp
      | cons c cs ihc =>
        intro init hnodup
        rw [List.nodup_cons] at hnodup
        rw [List.foldl_cons, List.foldl_cons]
        by_cases hxc : x = c
        · subst hxc
          have hfcons : ((x :: xs).filter (fun y => y == x)).length =
              (xs.filter (fun y => y == x)).length + 1 := by
            simp
          rw [hfcons]
          simp only [List.mem_cons, true_or, true_and]
          cases hp : pred (dict[x]?.getD 0)
          · simp only [Bool.false_eq_true, ↓reduceIte, Nat.add_zero]
            have h := ihc init hnodup.2
            simp [hnodup.1] at h
            exact h
          · simp only [↓reduceIte]
            have h := ihc (init + ((xs.filter (fun y => y == x)).length + 1)) hnodup.2
            simp only [hnodup.1, false_and, ↓reduceIte, Nat.add_zero] at h
            have hshift : ∀ (ys : List Nat) (a b : Nat),
                ys.foldl (fun acc k => if pred (dict[k]?.getD 0) then
                  acc + (xs.filter (fun y => y == k)).length else acc) (a + b) =
                ys.foldl (fun acc k => if pred (dict[k]?.getD 0) then
                  acc + (xs.filter (fun y => y == k)).length else acc) a + b := by
              intro ys
              induction ys with
              | nil => intro a b; rfl
              | cons y ys ihy =>
                intro a b
                rw [List.foldl_cons, List.foldl_cons]
                cases pred (dict[y]?.getD 0)
                · exact ihy a b
                · simp only [↓reduceIte]
                  rw [show a + b + (xs.filter (fun z => z == y)).length =
                      (a + (xs.filter (fun z => z == y)).length) + b by omega]
                  exact ihy _ b
            rw [h, show init + ((xs.filter (fun y => y == x)).length + 1) =
                (init + (xs.filter (fun y => y == x)).length) + 1 by omega, hshift]
        · have hfcons : ((x :: xs).filter (fun y => y == c)).length =
              (xs.filter (fun y => y == c)).length := by
            simp [beq_false_of_ne hxc]
          rw [hfcons]
          simp only [List.mem_cons, hxc, false_or]
          cases pred (dict[c]?.getD 0)
          · exact ihc init hnodup.2
          · exact ihc _ hnodup.2
    rw [hstep (List.range dict.length) 0 List.nodup_range, ih hxs]
    have hxmem : x ∈ List.range dict.length := List.mem_range.mpr hx
    cases pred (dict[x]?.getD 0) <;> simp [hxmem]

/-- ✅ Proof of `T4_Template_NumericSegmentT1PushdownSalvage.Goal` (Scheme 64: `kTemplate`). -/
theorem t4_template_numeric_segment_t1_pushdown_salvage :
    T4_Template_NumericSegmentT1PushdownSalvage.Goal := by
  intro lits widths aVals bVals _ haLen hbLen hbnd
  constructor
  · intro heq
    unfold renderTemplate at heq
    have hzipA : (widths.zip aVals).length = widths.length := by
      rw [List.length_zip, haLen, Nat.min_self]
    have hzipB : (widths.zip bVals).length = widths.length := by
      rw [List.length_zip, hbLen, Nat.min_self]
    rw [hzipA, hzipB] at heq
    have hgetZip : ∀ (vs : List Nat) (k : Nat), vs.length = widths.length → k < widths.length →
        (widths.zip vs)[k]?.getD (0, 0) = (widths[k]?.getD 0, vs[k]?.getD 0) := by
      intro vs k hvlen hk
      have hzl : k < (widths.zip vs).length := by rw [List.length_zip, hvlen, Nat.min_self]; exact hk
      have hk_v : k < vs.length := by omega
      rw [List.getElem?_eq_getElem hzl, List.getElem_zip, Option.getD_some,
          List.getElem?_eq_getElem hk, List.getElem?_eq_getElem hk_v, Option.getD_some, Option.getD_some]
    have hdigEq := renderTemplate_foldl_eq lits (widths.zip aVals) (widths.zip bVals)
      widths.length (lits[0]?.getD [])
      (fun k hk => by rw [hgetZip aVals k haLen hk, hgetZip bVals k hbLen hk]) heq
    apply List.ext_getElem (by omega)
    intro k hk1 hk2
    have hk : k < widths.length := by omega
    have hd := hdigEq k hk
    rw [hgetZip aVals k haLen hk, hgetZip bVals k hbLen hk] at hd
    have ⟨_, _, haLt, hbLt⟩ := hbnd k hk
    have hvalEq := formatFixedDigits_inj (widths[k]?.getD 0) (aVals[k]?.getD 0) (bVals[k]?.getD 0)
      haLt hbLt hd
    rw [List.getElem?_eq_getElem hk1, List.getElem?_eq_getElem hk2,
        Option.getD_some, Option.getD_some] at hvalEq
    exact hvalEq
  · intro h; subst h; rfl

/-- ✅ Proof of `T4_DStream_GreedyCanonicalCodeMemcmpSalvage.Goal` (Scheme 65: `kDStream`). -/
theorem t4_dstream_greedy_canonical_code_memcmp_salvage :
    T4_DStream_GreedyCanonicalCodeMemcmpSalvage.Goal := by
  intro syms encodeGreedy s1 s2 hinv
  constructor
  · intro h
    have := congrArg (decodeSymTokens syms) h
    rwa [hinv s1, hinv s2] at this
  · intro h; subst h; rfl

end TinylambOpt.ResearchProofs.PaxChunk.CompressedJit.Tier4SequentialBoundary

-- C++ references to this model or its proof.
-- table/pax_chunk/pax_chunk.hpp
-- table/pax_chunk/pax_chunk_scan.cpp
-- table/pax_chunk/pax_chunk_aggregate.cpp
-- expression/jit.hpp
