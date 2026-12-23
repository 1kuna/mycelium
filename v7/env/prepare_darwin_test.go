package env

import (
	"os/user"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

// An installed worker gives images permissions that new files in them can't
// take, once its cache has been migrated.
func TestInstalledMacWorkerAdoptsPreparedImages(t *testing.T) {
	if _, err := user.LookupGroup("_mycelium_jobs"); err != nil {
		t.Skip("requires the macOS job group of an installed worker")
	}
	root := t.TempDir()
	installed := func(root string) contract.Runner {
		return runtime.New(runtime.Config{Installed: true, StateRoot: t.TempDir(), EnvironmentCache: root,
			PublicImages: PublicImageRoot(root), PrivateWheelCache: ProjectWheelCache(root), EnvironmentEntryParents: EnvironmentEntryParents(root)})
	}
	old := NewWithProjectWheels(root, nil, installed(root), nil, nil).(*Cache)
	writeTestImage(t, old.project, hash("kept"))
	if err := old.PruneRetired(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := NewPrepared(root, nil, installed(PreparedRoot(root))).(*Cache)
	r := testImageRecipe(emptyWheelLock())
	for _, c := range []*Cache{before.public, before.project} {
		// Publish as a build does: files first, then permissions.
		dir := writeTestImage(t, c, r.Key)
		if err := c.publishEnvironment(t.Context(), dir, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	c := NewWithProjectWheels(root, nil, installed(root), nil, nil).(*Cache)
	if err := c.RecoverBuilds(t.Context()); err != nil {
		t.Fatal(err)
	}
	c.AdoptPrepared(t.Context())(t.Context())
	for _, c := range []*Cache{c.public, c.project} {
		if m, err := readMarker(c.envDir(r.Key)); err != nil || checkImageTree(t.Context(), c.envDir(r.Key), m) != nil {
			t.Errorf("image not taken over in %s: %v", c.root, err)
		}
		// The permissions still reach the cache's own maintenance.
		if err := c.publishEnvironment(t.Context(), c.envDir(r.Key), func() error { return nil }); err != nil {
			t.Errorf("the image has unusable permissions: %v", err)
		}
	}
}
