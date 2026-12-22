package latticedb

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestNodesAndEdgesCarryTheirProperties(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "props.db"), OpenOptions{Create: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	var a, b NodeID
	check := func(tx *Tx) error {
		node, err := tx.GetNode(a)
		if err != nil {
			return err
		}
		if want := (map[string]Value{"name": "a", "n": int64(1)}); !reflect.DeepEqual(node.Properties, want) {
			t.Errorf("node properties = %#v, want %#v", node.Properties, want)
		}
		if node, err = tx.GetNode(b); err != nil {
			return err
		}
		if len(node.Properties) != 0 {
			t.Errorf("properties of a bare node = %#v", node.Properties)
		}
		for name, list := range map[string]func() ([]Edge, error){
			"outgoing":         func() ([]Edge, error) { return tx.GetOutgoingEdges(a) },
			"incoming":         func() ([]Edge, error) { return tx.GetIncomingEdges(b) },
			"outgoing by type": func() ([]Edge, error) { return tx.GetOutgoingEdgesByType(a, "LINKS", 0) },
			"incoming by type": func() ([]Edge, error) { return tx.GetIncomingEdgesByType(b, "LINKS", 0) },
		} {
			edges, err := list()
			if err != nil {
				return err
			}
			want := map[string]Value{"url": "https://x"}
			if len(edges) != 1 || !reflect.DeepEqual(edges[0].Properties, want) {
				t.Errorf("%s edges = %#v, want one with %#v", name, edges, want)
			}
		}
		return nil
	}

	err = db.Update(func(tx *Tx) error {
		node, err := tx.CreateNode(CreateNodeOptions{Labels: []string{"Doc"}, Properties: map[string]Value{"name": "a", "n": int64(1)}})
		if err != nil {
			return err
		}
		a = node.ID
		if node, err = tx.CreateNode(CreateNodeOptions{Labels: []string{"Doc"}}); err != nil {
			return err
		}
		b = node.ID
		if _, err = tx.CreateEdge(a, b, "LINKS", CreateEdgeOptions{Properties: map[string]Value{"url": "https://x"}}); err != nil {
			return err
		}
		return check(tx)
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if err := db.View(check); err != nil {
		t.Fatalf("view: %v", err)
	}
}
