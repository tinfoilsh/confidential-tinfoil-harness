package auth

import "testing"

// The control plane keys a workspace's rows, bucket tenant and usage by the
// same id, so the harness derives it exactly as pkg/contract's
// ChatWorkspaceAccountID does, pinned by the same vectors.
func TestChatWorkspaceAccountIDMatchesTheControlPlanes(t *testing.T) {
	for _, tc := range []struct{ user, org, want string }{
		{"user_a", "", "user_a"},
		{"user_a", "org_b", "ws_e2dlwnpv6rvmr2sdgrwflxrcuw"},
		{"user_2NNEqL2nrIRdJ194ndJqAHwEfxC", "org_2Z3kq1h5H4mUu6a7Zx9KzVbF5Qe", "ws_kwpze4njyn4wr52yeodqc6xrye"},
	} {
		if got := ChatWorkspaceAccountID(tc.user, tc.org); got != tc.want {
			t.Errorf("ChatWorkspaceAccountID(%q, %q) = %q, want %q", tc.user, tc.org, got, tc.want)
		}
	}
}
