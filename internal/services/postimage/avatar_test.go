package postimage

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestKeepAvatar(t *testing.T) {
	f := setup(t)
	keep := func(link string) string {
		t.Helper()
		saved, err := f.service.KeepAvatar(context.Background(), "17", link)
		if err != nil {
			t.Fatal(err)
		}
		return saved
	}

	first := keep(*f.link("a.jpg", time.Hour))
	if !strings.HasPrefix(first, "https://ours/avatars/17-") {
		t.Errorf("saved at %s", first)
	}
	if f.storage.widths[0] != avatarWidth {
		t.Errorf("stored %d px wide", f.storage.widths[0])
	}
	if again := keep(*f.link("a.jpg", 2*time.Hour)); again != first {
		t.Errorf("the same picture moved to %s", again)
	}
	if changed := keep(*f.link("b.jpg", time.Hour)); changed == first {
		t.Error("a new picture kept the cached path")
	}
	if _, err := f.service.KeepAvatar(context.Background(), "17", *f.link("gone", time.Hour)); err == nil {
		t.Error("a failed download must be an error")
	}
}
