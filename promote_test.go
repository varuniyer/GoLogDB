package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gologdb/store"
)

func TestPromoteRefusalsFollowTheStateTheSequencesAndTheCount(t *testing.T) {
	upToDate := synchronousState{state: store.UpToDate, required: 1, counted: 1}
	five, nine := uint64(5), uint64(9)
	for name, testCase := range map[string]struct {
		state    synchronousState
		found    bool
		sequence uint64
		primary  *uint64
		others   []uint64
		want     int
	}{
		"up to date with nothing else known": {upToDate, true, 5, nil, nil, 0},
		"no state file":                      {synchronousState{}, false, 5, nil, nil, 1},
		"behind":                             {synchronousState{state: store.Behind, required: 1, counted: 1}, true, 5, nil, nil, 1},
		"a primary that waited for nobody":   {synchronousState{state: store.UpToDate}, true, 5, nil, nil, 1},
		"the primary's sequence is held":     {upToDate, true, 5, &five, nil, 0},
		"the primary's sequence is above":    {upToDate, true, 5, &nine, nil, 1},
		"counted above required, none given": {synchronousState{state: store.UpToDate, required: 1, counted: 2}, true, 5, nil, nil, 1},
		"counted above required, one given":  {synchronousState{state: store.UpToDate, required: 1, counted: 2}, true, 5, nil, []uint64{4}, 0},
		"another follower is above":          {synchronousState{state: store.UpToDate, required: 1, counted: 2}, true, 5, nil, []uint64{9}, 1},
		"three counted for two":              {synchronousState{state: store.UpToDate, required: 2, counted: 3}, true, 5, nil, []uint64{5}, 0},
	} {
		if got := promoteRefusals(testCase.state, testCase.found, testCase.sequence, testCase.primary, testCase.others); len(got) != testCase.want {
			t.Errorf("%s: %d reasons, %q", name, len(got), got)
		}
	}
}

// TestPromoteTakesTheSequencesThatItIsGiven runs the command on follower directories that hold a role file, a state
// file, and no commits. Each refusal leaves the role file, and -accept-loss removes it.
func TestPromoteTakesTheSequencesThatItIsGiven(t *testing.T) {
	built := buildBinary(t)
	followerContent := func(state string) string {
		directory := t.TempDir()
		for name, content := range map[string]string{roleFile: roleText, synchronousStateFile: state} {
			if content != "" {
				if err := os.WriteFile(filepath.Join(directory, name), []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}
		return directory
	}
	committed := t.TempDir()
	opened, err := store.Open(committed)
	if err != nil {
		t.Fatal(err)
	}
	if err := opened.Update(func(transaction *store.Transaction) error {
		transaction.Put([]byte("key"), []byte("value"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
	for name, testCase := range map[string]struct {
		state     string
		arguments []string
		promoted  bool
	}{
		"up to date":                  {"2 1 1 0\n", nil, true},
		"a state file that is absent": {"", nil, false},
		"an old primary above":        {"2 1 1 0\n", []string{"-primary-sequence", "3"}, false},
		"an old primary held":         {"2 1 1 0\n", []string{"-primary-sequence", "0"}, true},
		"an old primary's directory":  {"2 1 1 0\n", []string{"-primary-data", committed}, false},
		"counted above required":      {"2 1 2 0\n", []string{"-other-sequences", "0"}, true},
		"another follower above":      {"2 1 2 0\n", []string{"-other-sequences", "4"}, false},
		"the loss accepted":           {"1 1 1 0\n", []string{"-accept-loss"}, true},
	} {
		directory := followerContent(testCase.state)
		_, logged, status := run(t, built, append([]string{"promote", "-data-directory", directory}, testCase.arguments...)...)
		_, err := os.Stat(filepath.Join(directory, roleFile))
		if promoted := status == 0 && err != nil; promoted != testCase.promoted || (!testCase.promoted && (status == 0 || !strings.Contains(logged, "-accept-loss"))) {
			t.Errorf("%s: promoted %v, want %v, status %d, log %q", name, promoted, testCase.promoted, status, logged)
		}
	}
	if _, logged, status := run(t, built, "promote", "-data-directory", followerContent("2 1 1 0\n"), "-primary-sequence", "1", "-primary-data", committed); status != 2 {
		t.Errorf("both primary flags ended with status %d and %q", status, logged)
	}
}
