package myce

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/internal/filestore"
)

// Replay the retained-history trigger with real SQLite and current frozen refs.
// A timestamp-only update must not rewrite
// the unchanged history to the WAL. No wall-clock performance assertion is used.
func TestQueueHistoryDoesNotAmplifyControlWrites(t *testing.T) {
	q, c := fixture(t)
	var seq int
	var name, path string
	if err := q.db.QueryRow("PRAGMA database_list").Scan(&seq, &name, &path); err != nil {
		t.Fatal(err)
	}
	root := q.root
	q.s.Extensions = map[string]Extension{}
	for i := 0; i < 32; i++ {
		name := fmt.Sprintf("fixture-%d", i)
		e := fakeExtension(t)
		e.Name = name
		e.Baselines = map[string]ExtensionBaseline{"extension:" + name: e.Baselines["extension:sample"]}
		e.Files["fixture"] = make([]byte, 600<<10)
		e = freezeComposition(t, e)
		if err := q.files.freezeExtension(&e); err != nil {
			t.Fatal(err)
		}
		q.s.Extensions[extensionKey(e)] = e
	}
	want := map[string]Extension{}
	digests := map[string]bool{}
	for key, e := range q.s.Extensions {
		want[key] = registeredExtension(t, q, key)
		digests[e.FilesRef.SHA256] = true
	}
	recipe := EnvironmentRecipe{
		Files:  map[string][]byte{"fixture": []byte("job bundle")},
		Build:  []string{strings.Repeat("a", q.persistencePageBytes)},
		Assets: FileManifest{"asset": filestore.RefOf([]byte("ordinary asset"))},
	}
	if err := q.files.freezeRecipe(&recipe, nil); err != nil {
		t.Fatal(err)
	}
	digests[recipe.FilesRef.SHA256] = true
	recipes := map[string]EnvironmentRecipe{"fixture": recipe, "repeat": recipe}
	if err := q.update(func() error {
		q.putJob("fixture", &Job{
			ID: "fixture", Spec: spec("experiment"), State: "succeeded", ReleaseConfirmed: true,
			EnvironmentRecipes: recipes,
		})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Production still holds split rows in the r6.77 shared-reference form
	// (their frozen recipes sit only in "$refs"); slice 4's replay missed such
	// blobs. Rewrite the fixture's recipes into that form.
	var err error
	var data []byte
	recipesKey := fieldPrefix("jobs/fixture") + base64.RawURLEncoding.EncodeToString([]byte("environment_recipes"))
	if err = q.db.QueryRow("SELECT data FROM queue_state WHERE key=?", recipesKey).Scan(&data); err != nil {
		t.Fatal("fixture needs a split recipe field:", err)
	}
	var stored map[string]json.RawMessage
	if err = json.Unmarshal(data, &stored); err != nil {
		t.Fatal(err)
	}
	refsKey := fieldPrefix("jobs/fixture") + base64.RawURLEncoding.EncodeToString([]byte("$refs"))
	for key, value := range map[string]string{refsKey: "[" + string(stored["fixture"]) + "]", recipesKey: `{"fixture":{"$ref":0},"repeat":{"$ref":0}}`} {
		if _, err = q.db.Exec(upsertQueueState, key, value); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = q.db.Exec("DROP TABLE file_references; DROP TABLE file_reference_index"); err != nil {
		t.Fatal(err)
	}
	q.Close()
	if got, err := ReplayBlobDigests(path); err != nil || !slices.Equal(got, slices.Sorted(maps.Keys(digests))) {
		t.Fatalf("replay digest list = %v, %v", got, err)
	}
	q, err = Open(path, root, c)
	if err != nil {
		t.Fatal(err)
	}
	for key, expected := range want {
		if !reflect.DeepEqual(registeredExtension(t, q, key), expected) {
			t.Fatal("retained history changed during restart")
		}
	}
	if err = q.Tick(); err != nil {
		t.Fatal(err)
	}
	if _, err = q.db.Exec("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA wal_autocheckpoint=0"); err != nil {
		t.Fatal(err)
	}
	c.Advance(137 * time.Millisecond)
	if err = q.Tick(); err != nil {
		t.Fatal(err)
	}
	wal, err := os.Stat(path + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	// Normal metadata fits comfortably below this budget; the old implementation
	// writes approximately 26 MB for the same single control update.
	if wal.Size() > 256<<10 {
		t.Errorf("control update rewrote retained history: %d WAL bytes", wal.Size())
	}
	q.Close()
	q, err = Open(path, root, c)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	for key, expected := range want {
		if !reflect.DeepEqual(registeredExtension(t, q, key), expected) {
			t.Fatal("retained history lost on restart")
		}
	}
}
