package store

import "testing"

func TestExistsFollowsPutsAndDeletes(t *testing.T) {
	s, err := openOn(newMemFS(nil), "d")
	if err != nil {
		t.Fatal(err)
	}
	model := map[string]bool{}
	for i, key := range []string{"a", "b", "", "a", "c", "b", "", "a"} {
		model[key] = i%3 != 2
		if err := s.Update(func(tx *Transaction) error {
			if model[key] {
				tx.Put([]byte(key), nil)
			} else {
				tx.Delete([]byte(key))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		s.View(func(r Reader) error {
			for _, asked := range []string{"a", "b", "c", "", "d"} {
				if r.Exists([]byte(asked)) != model[asked] {
					t.Errorf("after step %d, Exists(%q) is %v", i, asked, !model[asked])
				}
			}
			return nil
		})
	}
}
