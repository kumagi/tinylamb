import TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_de6dc86be9
open TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback

namespace V1
def flushBlocked (s : Slot) (t : Image) (wal : Nat) : Bool :=
  t.incarnation != s.live.incarnation || wal < t.wal ||
    s.disk.any (fun d => d.incarnation == t.incarnation && t.revision < d.revision)

theorem finish_allowed (s : Slot) (t : Image) (wal : Nat) (h : flushBlocked s t wal = false) :
    finish s t wal = {s with disk := some t, dirty := s.live != t} := by
  unfold finish flushBlocked at *
  simp [h]

theorem no_newer_disk (s : Slot) (new : Image)
    (h : s.disk.all (fun d => d.incarnation != new.incarnation || d.revision ≤ new.revision) = true) :
    s.disk.any (fun d => d.incarnation == new.incarnation && new.revision < d.revision) = false := by
  cases hsd : s.disk with
  | none => simp [hsd]
  | some d =>
      simp [hsd] at h ⊢
      intro hd
      exact h.elim (fun hne => False.elim (hne hd)) id

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_de6dc86be9
