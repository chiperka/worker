package instruction

import (
	"encoding/base64"
	"encoding/json"
	"testing"
)

func TestResponseDataKeepsBinaryBodyThroughJSON(t *testing.T) {
	const pdf = "%PDF-1.7\n%\xff\xfe\x00\x80"
	raw, err := json.Marshal(responseData(200, nil, pdf))
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Size   int    `json:"body_size"`
		Base64 string `json:"body_base64"`
	}
	json.Unmarshal(raw, &got)
	body, _ := base64.StdEncoding.DecodeString(got.Base64)
	if string(body) != pdf || got.Size != len(pdf) {
		t.Fatalf("got %q, size %d", body, got.Size)
	}
	if _, ok := responseData(200, nil, `{"a":"ž"}`)["body_base64"]; ok {
		t.Fatal("a text body must not be sent twice")
	}
}
