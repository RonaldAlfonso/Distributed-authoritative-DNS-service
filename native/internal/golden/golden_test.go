package golden

import "testing"

// The loader reads every golden file whole. The counts are those of the files on 2026-12-15: a change in them must be deliberate.
func TestTheGoldenFilesLoad(t *testing.T) {
	dns, err := DNS()
	if err != nil {
		t.Fatal(err)
	}
	if len(dns.Vectors) != 31 || dns.Zone == "" {
		t.Fatalf("vectors.json: %d vectors, zone %q", len(dns.Vectors), dns.Zone)
	}
	if _, err := Read(dns.Zone); err != nil {
		t.Fatalf("the zone of vectors.json: %v", err)
	}
	for _, v := range dns.Vectors {
		if len(v.Query) == 0 || v.Response != nil && len(v.Response) < 12 {
			t.Errorf("%s: a query is bytes, and a response a DNS message with its 12-byte header", v.ID)
		}
	}
	frames, err := Frames()
	if err != nil {
		t.Fatal(err)
	}
	if len(frames.Vectors) != 11 || frames.Cluster == "" {
		t.Fatalf("frames.json: %d vectors, cluster %q", len(frames.Vectors), frames.Cluster)
	}
	auth, err := Auth()
	if err != nil {
		t.Fatal(err)
	}
	if len(auth.Vectors) != 3 || len(auth.Secret) != 32 {
		t.Fatalf("auth.json: %d vectors, secret of %d bytes", len(auth.Vectors), len(auth.Secret))
	}
}
