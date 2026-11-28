namespace TinylambOpt.ResearchProofs.ListZipIdxCommon

theorem zipIdx_add {α : Type _} (xs : List α) (n m : Nat) :
    xs.zipIdx (n + m) = (xs.zipIdx n).map (fun (v, i) => (v, i + m)) := by
  induction xs generalizing n with
  | nil => rfl
  | cons x xs ih =>
      simp only [List.zipIdx_cons, List.map_cons]
      have h : n + m + 1 = (n + 1) + m := by omega
      rw [h, ih (n + 1)]

theorem zipIdx_shift {α : Type _} (xs : List α) (n m : Nat) :
    xs.zipIdx (n + m) = (xs.zipIdx n).map (fun (v, i) => (v, i + m)) :=
  zipIdx_add xs n m

theorem zipIdx_succ {α : Type _} (l : List α) (n : Nat) :
    l.zipIdx (n + 1) = (l.zipIdx n).map (fun x => (x.1, x.2 + 1)) := by
  simpa using zipIdx_add l n 1

theorem zipIdx_append {α : Type _} (xs ys : List α) (n : Nat) :
    (xs ++ ys).zipIdx n = xs.zipIdx n ++ ys.zipIdx (n + xs.length) := by
  induction xs generalizing n with
  | nil => simp
  | cons x xs ih =>
      simp only [List.cons_append, List.zipIdx_cons, List.length_cons]
      have h : n + (xs.length + 1) = (n + 1) + xs.length := by omega
      rw [h, ih (n + 1)]

end TinylambOpt.ResearchProofs.ListZipIdxCommon
