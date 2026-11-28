import TinylambOpt.ResearchProofs.SharedPairs.Pair_b17971aa7e
import TinylambOpt.ResearchGoals.JitKernels.PackedFieldLoads
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7b61cba875
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b17971aa7e.V1 (extract_step mod_pow_add pow_shift_split shift_mod_pow)
open TinylambOpt.ResearchGoals.JitKernels.PackedFieldLoads
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem fromLittle_nil : fromLittle [] = 0 := rfl

theorem fromLittle_cons (b : Nat) (bs : Bytes) :
    fromLittle (b :: bs) = b + 256 * fromLittle bs := rfl

theorem fromLittle_take_mod (bs : Bytes) (h : ∀ b ∈ bs, b < 256) :
    ∀ m : Nat, fromLittle (bs.take m) = fromLittle bs % 256 ^ m := by
  induction bs with
  | nil => intro m; rw [List.take_nil, fromLittle_nil, Nat.zero_mod]
  | cons b t ih =>
    intro m
    cases m with
    | zero =>
      rw [List.take_zero, fromLittle_nil, Nat.pow_zero, Nat.mod_one]
    | succ m =>
      have hb : b < 256 := h b List.mem_cons_self
      have hE : fromLittle t % 256 ^ m < 256 ^ m :=
        Nat.mod_lt _ (Nat.pow_pos (by omega : (0 : Nat) < 256))
      have h1 : fromLittle ((b :: t).take (m + 1)) = b + 256 * (fromLittle t % 256 ^ m) := by
        rw [List.take_succ_cons, fromLittle_cons,
          ih (fun x hx => h x (List.mem_cons_of_mem b hx)) m]
      have h2 : fromLittle (b :: t) % 256 ^ (m + 1) = b + 256 * (fromLittle t % 256 ^ m) := by
        have hd : fromLittle t = 256 ^ m * (fromLittle t / 256 ^ m) +
            fromLittle t % 256 ^ m := (Nat.div_add_mod _ _).symm
        have h3 : 256 * (256 ^ m * (fromLittle t / 256 ^ m)) =
            (256 ^ m * 256) * (fromLittle t / 256 ^ m) := by
          rw [← Nat.mul_assoc, Nat.mul_comm 256 (256 ^ m)]
        conv => lhs; rw [fromLittle_cons, Nat.pow_succ, hd, Nat.mul_add, h3,
          Nat.add_left_comm b (256 ^ m * 256 * (fromLittle t / 256 ^ m)) _,
          Nat.add_comm (256 ^ m * 256 * (fromLittle t / 256 ^ m)) _,
          Nat.add_mul_mod_self_left]
        refine Nat.mod_eq_of_lt ?_
        omega
      rw [h1, h2]

theorem fromLittle_drop_div (bs : Bytes) (h : ∀ b ∈ bs, b < 256) :
    ∀ s : Nat, fromLittle (bs.drop s) = fromLittle bs / 256 ^ s := by
  induction bs with
  | nil => intro s; rw [List.drop_nil, fromLittle_nil, Nat.zero_div]
  | cons b t ih =>
    intro s
    cases s with
    | zero => rw [List.drop_zero, Nat.pow_zero, Nat.div_one]
    | succ s =>
      have hb : b < 256 := h b List.mem_cons_self
      have h1 : (b + 256 * fromLittle t) / 256 = fromLittle t := by
        rw [Nat.add_mul_div_left _ _ (by omega : (0 : Nat) < 256),
          Nat.div_eq_of_lt hb, Nat.zero_add]
      rw [List.drop_succ_cons,
        ih (fun x hx => h x (List.mem_cons_of_mem b hx)) s, fromLittle_cons,
        Nat.pow_succ, Nat.mul_comm (256 ^ s) 256, ← Nat.div_div_eq_div_mul, h1]

theorem window_eq (bs : Bytes) (s m : Nat) (hb : ∀ b ∈ bs, b < 256) :
    fromLittle ((bs.drop s).take m) = fromLittle bs / 256 ^ s % 256 ^ m := by
  rw [fromLittle_take_mod _ (fun b hbd => hb b (List.mem_of_mem_drop hbd)),
    fromLittle_drop_div bs hb]

theorem load_eq_extract (bs : Bytes) (w i n : Nat) (hb : ∀ b ∈ bs, b < 256)
    (hwin : i * w % 8 + w ≤ 8 * n) :
    load bs w i n = (fromLittle bs / 2 ^ (i * w)) % 2 ^ w := by
  have h8 : ∀ (k : Nat), 256 ^ k = 2 ^ (8 * k) := by
    intro k
    rw [show (256 : Nat) = 2 ^ 8 from rfl, Nat.pow_mul]
  unfold load
  rw [window_eq bs (i * w / 8) n hb, h8, h8, extract_step _ (i * w % 8) w n hwin,
    pow_shift_split i w, ← Nat.div_div_eq_div_mul]

theorem takeAt_eq_extract (bs : Bytes) (w i : Nat) (hb : ∀ b ∈ bs, b < 256) :
    takeAt bs w i = (fromLittle bs / 2 ^ (i * w)) % 2 ^ w := by
  have hw : i * w % 8 + w ≤ 8 * byteCount (i * w % 8 + w) := by
    unfold byteCount
    omega
  show (fromLittle ((bs.drop (i * w / 8)).take (byteCount (i * w % 8 + w))) /
    2 ^ (i * w % 8)) % 2 ^ w = (fromLittle bs / 2 ^ (i * w)) % 2 ^ w
  exact load_eq_extract bs w i _ hb hw

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7b61cba875
