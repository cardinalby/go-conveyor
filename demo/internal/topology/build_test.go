package topology

import "testing"

// TestBuildNamesStartingStage: Spec.StartName names the conveyor's start stage, and an empty one keeps "start".
func TestBuildNamesStartingStage(t *testing.T) {
	for _, tc := range []struct{ name, want string }{{"Read", "Read"}, {"", "start"}} {
		built, err := Build(Spec{StartName: tc.name})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		if got := built.Handles[StartID].String(); got != tc.want {
			t.Fatalf("StartName %q: start stage name = %q, want %q", tc.name, got, tc.want)
		}
	}
}
