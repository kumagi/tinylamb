import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81
import TinylambOpt.ResearchGoals.StorageExecution.GrammarScans
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_96ae14611c
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8a12eec81.V1 (StepBounded applyT_power_zero chain_length getD_range power_length)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.GrammarScans

namespace V1
theorem applyT_chain (a b : Table) (q : Nat) (hq : q < a.length) :
    applyT (chain a b) q = applyT b (applyT a q) := by
  have hq' : q < (chain a b).length := by simpa [chain_length] using hq
  have haopt : a[q]? = some (a[q]) := by simp [List.getElem?_eq_getElem hq]
  simp [applyT, chain, haopt]

theorem compile_length (r : Reader) (x : Rope) : (compile r x).length = r.states := by
  induction x generalizing r with
  | lit s => simp [compile]
  | cat a b ihA ihB => simp [compile, chain_length, ihA]
  | rep n a ihA =>
      change (power n (compile r a)).length = r.states
      rw [power_length]
      exact ihA r

theorem foldl_append_step (r : Reader) (xs ys : Bytes) (q : Nat) :
    (xs ++ ys).foldl r.step q = ys.foldl r.step (xs.foldl r.step q) := by
  induction xs generalizing q with
  | nil => simp
  | cons x xs ih => simp [ih]

theorem foldl_flatten_replicate_succ (r : Reader) (n : Nat) (xs : Bytes) (q : Nat) :
    ((List.replicate (n + 1) xs).flatten).foldl r.step q =
      xs.foldl r.step (((List.replicate n xs).flatten).foldl r.step q) := by
  rw [List.replicate_succ']
  simp [List.flatten_append]

theorem foldl_flatten_replicate_add (r : Reader) (m n : Nat) (xs : Bytes) (q : Nat) :
    ((List.replicate (m + n) xs).flatten).foldl r.step q =
      ((List.replicate n xs).flatten).foldl r.step (((List.replicate m xs).flatten).foldl r.step q) := by
  induction n generalizing q with
  | zero => simp
  | succ n ih =>
      rw [show m + (n + 1) = (m + n) + 1 by omega]
      rw [foldl_flatten_replicate_succ r (m + n) xs q]
      rw [ih]
      rw [foldl_flatten_replicate_succ r n xs (List.foldl r.step q (List.replicate m xs).flatten)]

theorem foldl_step_bounded {r : Reader} (hb : StepBounded r) (xs : Bytes) {q : Nat}
    (hq : q < r.states) : xs.foldl r.step q < r.states := by
  induction xs generalizing q with
  | nil => simpa
  | cons x xs ih => exact ih (hb q x hq)

theorem applyT_compile_eq_foldl {r : Reader} (hb : StepBounded r) (x : Rope) {q : Nat}
    (hq : q < r.states) : applyT (compile r x) q = (expand x).foldl r.step q := by
  induction x generalizing q with
  | lit s =>
      have hqrange : q < (List.range r.states).length := by simpa using hq
      rw [show compile r (.lit s) = (List.range r.states).map (fun q => s.foldl r.step q) by rfl]
      simp [applyT, expand, List.getElem?_eq_getElem hqrange]
  | cat a b ihA ihB =>
      have hqA : applyT (compile r a) q < r.states := by
        rw [ihA hq]
        exact foldl_step_bounded hb (expand a) hq
      have ihBqA : applyT (compile r b) ((expand a).foldl r.step q) =
          (expand b).foldl r.step ((expand a).foldl r.step q) := by
        simpa [ihA hq] using ihB hqA
      rw [show compile r (.cat a b) = chain (compile r a) (compile r b) by rfl]
      rw [applyT_chain (compile r a) (compile r b) q (by rw [compile_length]; exact hq)]
      rw [ihA hq, ihBqA]
      simp [expand]
  | rep n a ihA =>
      have hpow : ∀ m q, q < r.states →
          applyT (power m (compile r a)) q =
            ((List.replicate m (expand a)).flatten).foldl r.step q := by
        intro m
        induction m using Nat.strongRecOn with
        | _ m ihM =>
            intro q hq
            by_cases hm : m = 0
            · subst m
              simp [applyT_power_zero (compile r a) q (by rw [compile_length]; exact hq)]
            · have hpos : 0 < m := by omega
              have hhalf : m / 2 < m := Nat.div_lt_self hpos (by decide : 1 < 2)
              have ihH := ihM (m / 2) hhalf
              have hHq : applyT (power (m / 2) (compile r a)) q =
                  ((List.replicate (m / 2) (expand a)).flatten).foldl r.step q := ihH q hq
              have hHqBound : ((List.replicate (m / 2) (expand a)).flatten).foldl r.step q <
                  r.states := foldl_step_bounded hb _ hq
              have hSq : applyT (chain (power (m / 2) (compile r a)) (power (m / 2) (compile r a))) q =
                  ((List.replicate (m / 2 + m / 2) (expand a)).flatten).foldl r.step q := by
                rw [applyT_chain _ _ q (by rw [power_length, compile_length]; exact hq)]
                rw [hHq]
                rw [show applyT (power (m / 2) (compile r a))
                      (((List.replicate (m / 2) (expand a)).flatten).foldl r.step q) =
                    ((List.replicate (m / 2) (expand a)).flatten).foldl r.step
                      (((List.replicate (m / 2) (expand a)).flatten).foldl r.step q) from
                  ihH _ hHqBound]
                rw [foldl_flatten_replicate_add]
              unfold power
              rw [dite_eq_right hm]
              dsimp only
              split
              · rename_i hev
                have hev0 : m % 2 = 0 := by simpa using hev
                have hm2 : m / 2 + m / 2 = m := by omega
                simpa [hm2] using hSq
              · rename_i hod
                have hod0 : m % 2 ≠ 0 := by simpa using hod
                have hmodlt : m % 2 < 2 := Nat.mod_lt m (by decide : 0 < 2)
                have hm2 : m / 2 + m / 2 + 1 = m := by omega
                rw [applyT_chain (chain (power (m / 2) (compile r a)) (power (m / 2) (compile r a)))
                      (compile r a) q (by rw [chain_length, power_length, compile_length]; exact hq)]
                rw [hSq]
                have hSqBound : ((List.replicate (m / 2 + m / 2) (expand a)).flatten).foldl r.step q <
                    r.states := foldl_step_bounded hb _ hq
                rw [ihA hSqBound]
                have hsucc := foldl_flatten_replicate_succ r (m / 2 + m / 2) (expand a) q
                simpa [hm2] using hsucc.symm
      show applyT (power n (compile r a)) q =
        List.foldl r.step q ((List.replicate n (expand a)).flatten)
      exact hpow n q hq

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_96ae14611c
