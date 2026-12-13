package contract

import (
	"encoding/base64"
	"strconv"
	"strings"
)

// DeclaredUpload parses the tus fields captured before streaming the payload.
func DeclaredUpload(metadata, length string) (FileRef, bool) {
	size, err := strconv.ParseInt(length, 10, 64)
	if err != nil {
		return FileRef{}, false
	}
	ref := FileRef{SizeBytes: size}
	for _, pair := range strings.Split(metadata, ",") {
		key, encoded, _ := strings.Cut(strings.TrimSpace(pair), " ")
		if key == "sha256" {
			value, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				return FileRef{}, false
			}
			ref.SHA256 = string(value)
		}
	}
	return ref, ref.Valid()
}

func (ref FileRef) Valid() bool { return ValidSHA(ref.SHA256) && ref.SizeBytes >= 0 }

// ValidSHA accepts canonical lower-case SHA-256 strings.
func ValidSHA(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return false
		}
	}
	return true
}
