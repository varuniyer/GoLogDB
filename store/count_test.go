package store

import (
	"math/rand/v2"
	"testing"
)

// TestCountMatchesAMap counts random prefixes after random commits.
func TestCountMatchesAMap(t *testing.T) {
	s, err := openOn(newMemFS(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	random := rand.New(rand.NewPCG(4, 4))
	model := map[string]Entry{}
	for range 300 {
		commitRandomly(t, s, random, model)
		drawn := randomPrefix(random, model)
		s.View(func(r Reader) error {
			if count := r.Count(drawn.prefix); count != len(drawn.entries) {
				t.Fatalf("Count(%q) = %d and the model holds %d", drawn.prefix, count, len(drawn.entries))
			}
			return nil
		})
	}
}
