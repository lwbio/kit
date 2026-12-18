package aip_test

import (
	"cmp"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lwbio/kit/aip"
	"github.com/lwbio/kit/aip/filtering"
	pb "github.com/lwbio/kit/internal/testpb"
	"go.einride.tech/aip/ordering"
)

type partition uint32
type walkRow struct {
	Title     string
	Created   time.Time `aip:"create_time"`
	Partition partition `aip:"unique"`
	ID        int       `aip:"unique"`
	Visible   bool
}

// Compare complete page walks against a single sort independent of the
// pager's comparator, including ties at each level of the composite key.
func TestPageWalk(t *testing.T) {
	var rows []walkRow
	for titleIndex, title := range []string{"a", "b", "excluded"} {
		for _, ns := range []int64{0, 1} {
			for group := partition(1); group <= 3; group++ {
				for id := 1; id <= 4; id++ {
					rows = append(rows, walkRow{title, time.Unix(1, ns), group, titleIndex*8 + int(ns)*4 + id, id != 2})
				}
			}
		}
	}
	for _, tc := range []struct {
		order             string
		titleDir, timeDir int
	}{
		{"title, create_time", 1, 1}, {"title desc, create_time", -1, 1},
		{"title, create_time desc", 1, -1}, {"title desc, create_time desc", -1, -1},
	} {
		t.Run(tc.order, func(t *testing.T) {
			sorted := slices.Clone(rows)
			slices.SortFunc(sorted, func(a, b walkRow) int {
				return cmp.Or(tc.titleDir*cmp.Compare(a.Title, b.Title), tc.timeDir*a.Created.Compare(b.Created),
					tc.timeDir*cmp.Compare(a.Partition, b.Partition), tc.timeDir*cmp.Compare(a.ID, b.ID))
			})
			var want []walkRow
			for _, r := range sorted {
				if (r.Title == "a" || r.Title == "b") && r.Visible && (r.Partition == 1 || r.Partition == 3) {
					want = append(want, r)
				}
			}
			for _, size := range []int32{1, 2, 5, 12, 24, 25} {
				req := &pb.ListItemsRequest{PageSize: size, OrderBy: tc.order, Filter: `title = "a" OR title = "b"`}
				var got []walkRow
				for {
					p, err := aip.NewPager[walkRow](req)
					if err != nil {
						t.Fatal(err)
					}
					p.Filter = filtering.And(p.Filter, filtering.Eq("visible", filtering.Bool(true)),
						filtering.Or(filtering.Eq("partition", filtering.Uint(uint32(1))), filtering.Eq("partition", filtering.Uint(uint32(3)))))
					pred, err := filtering.Compile(p.Filter, map[string]string{"visible": "bool", "partition": "uint", "title": "string", "create_time": "time", "id": "int"})
					if err != nil {
						t.Fatal(err)
					}
					var batch []walkRow
					for _, row := range sorted {
						if pred.Matches(func(name string) any {
							switch name {
							case "title":
								return row.Title
							case "create_time":
								return row.Created
							case "partition":
								return row.Partition
							case "id":
								return row.ID
							case "visible":
								return row.Visible
							}
							panic(name)
						}) {
							batch = append(batch, row)
							if len(batch) == p.Limit {
								break
							}
						}
					}
					page, next, err := p.Result(batch)
					if err != nil {
						t.Fatal(err)
					}
					end := min(len(got)+int(size), len(want))
					if !slices.Equal(page, want[len(got):end]) || (next == "") != (end == len(want)) {
						t.Fatalf("size %d at offset %d: got %v (more=%t), want %v (more=%t)", size, len(got), page, next != "", want[len(got):end], end < len(want))
					}
					got = append(got, page...)
					if next == "" {
						break
					}
					req.PageToken = next
				}
			}
		})
	}
}

// The client can already order by part of the composite key. Append only the
// missing part and keep the direction requested for the existing part.
func TestPartiallyOrderedUniqueKey(t *testing.T) {
	type title string
	type item struct {
		Title      title `aip:"unique"`
		CreateTime time.Time
		ID         uuid.UUID `aip:"unique"`
	}
	lo, hi := uuid.UUID{15: 1}, uuid.UUID{15: 2}
	stamp := time.Unix(1, 0)
	req := &pb.ListItemsRequest{PageSize: 1, OrderBy: "title desc, create_time"}
	first, err := aip.NewPager[item](req)
	if err != nil {
		t.Fatal(err)
	}
	want := []ordering.Field{{Path: "title", Desc: true}, {Path: "create_time"}, {Path: "id"}}
	if !slices.Equal(first.OrderBy.Fields, want) {
		t.Fatal(first.OrderBy.Fields)
	}
	_, req.PageToken, err = first.Result([]item{{"b", stamp, lo}, {"b", stamp, hi}})
	if err != nil {
		t.Fatal(err)
	}
	second, err := aip.NewPager[item](req)
	if err != nil {
		t.Fatal(err)
	}
	pred, err := filtering.Compile(second.Filter, map[string]string{"title": "string", "create_time": "time", "id": "string"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		row  item
		want bool
	}{
		{item{"c", stamp, hi}, false},
		{item{"b", stamp, lo}, false},
		{item{"b", stamp, hi}, true},
		{item{"a", stamp, lo}, true},
	} {
		fields := map[string]any{"title": tc.row.Title, "create_time": tc.row.CreateTime, "id": tc.row.ID}
		if got := pred.Matches(func(name string) any { return fields[name] }); got != tc.want {
			t.Errorf("%v matched=%v", tc.row, got)
		}
	}
}

// A larger suffix must never resurrect a row from an earlier partition.
func TestCompositeKeyDoesNotRepeatEarlierPartition(t *testing.T) {
	type item struct {
		Shard int   `aip:"unique"`
		ID    int64 `aip:"unique"`
	}
	req := &pb.ListItemsRequest{PageSize: 2}
	first, err := aip.NewPager[item](req)
	if err != nil {
		t.Fatal(err)
	}
	rows := []item{{1, 99}, {2, 1}, {2, 2}}
	_, req.PageToken, err = first.Result(rows)
	if err != nil {
		t.Fatal(err)
	}
	second, err := aip.NewPager[item](req)
	if err != nil {
		t.Fatal(err)
	}
	pred, err := filtering.Compile(second.Filter, map[string]string{"shard": "int", "id": "int"})
	if err != nil {
		t.Fatal(err)
	}
	for i, row := range rows {
		match := pred.Matches(func(name string) any {
			if name == "shard" {
				return row.Shard
			}
			return row.ID
		})
		if match != (i == 2) {
			t.Errorf("row %v on second page: %t", row, match)
		}
	}
}
