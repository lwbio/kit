package gormquery

import "testing"

func TestUpdates(t *testing.T) {
	db := dryDB(t)
	values, err := Updates(db, &row{}, []string{"completed"})
	if err != nil || values["completed"] != false {
		t.Fatalf("explicit false: %v %v", values, err)
	}
	for _, name := range []string{"id", "project_id"} {
		if _, err := Updates(db, &row{}, []string{name}); err == nil {
			t.Errorf("accepted update to %s", name)
		}
	}
}
