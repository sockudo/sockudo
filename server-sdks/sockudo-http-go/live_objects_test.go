package sockudo

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLiveObjects(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("auth_signature") == "" {
			t.Error("unsigned request")
		}
		if r.Method == "POST" {
			if r.URL.Path != "/apps/1/channels/room/object" || q.Get("body_md5") == "" {
				t.Error("wrong publish request")
			}
			_, _ = w.Write([]byte(`{"channel":"room","objectIds":["root"],"messageId":"m"}`))
			return
		}
		if r.URL.Path != "/apps/1/channels/room/object/root" || q.Get("path") != "score&+#" {
			t.Error("wrong get request")
		}
		_, _ = w.Write([]byte("42"))
	}))
	defer server.Close()
	client := Client{AppID: "1", Key: "key", Secret: "secret", Host: strings.TrimPrefix(server.URL, "http://")}
	obj := client.Object("room")
	op := map[string]any{"counterCreate": map[string]int{"count": 42}, "path": "score"}
	id, err := obj.GenerateObjectID(op)
	if err != nil || !strings.HasPrefix(id.ObjectID, "counter:") {
		t.Fatal("ID generation failed", err)
	}
	result, err := obj.Publish([]any{op})
	if err != nil || result.MessageID != "m" {
		t.Fatal("publish failed", err)
	}
	value, err := obj.Get(ObjectGetParams{Path: "score&+#", ObjectID: "root"})
	if err != nil || string(value) != "42" {
		t.Fatal("get failed", err)
	}
}
