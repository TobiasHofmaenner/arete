/*
Copyright 2026 Tobias Hofmaenner.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"strings"
	"testing"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
)

func TestRedact(t *testing.T) {
	secrets := []string{"hunter2hunter2", "abc+/def==", "line-one\nline-two\n"}
	cases := []struct{ name, in, want string }{
		{"a known value", "login with hunter2hunter2 failed", "login with [redacted] failed"},
		{"a known value, URL-encoded", "GET /?k=abc%2B%2Fdef%3D%3D", "GET /?k=[redacted]"},
		{"a value with several lines", "line-two rejected", "[redacted] rejected"},
		{"user info in a URL", "pull https://bob:s3cr3t@registry.example.com/v2/ failed",
			"pull https://[redacted]@registry.example.com/v2/ failed"},
		{"the query of a URL", `Get "https://s3.example.com/b?X-Amz-Signature=beef&X-Amz-Date=1": EOF`,
			`Get "https://s3.example.com/b?[redacted]": EOF`},
		{"an environment variable", `RESTIC_PASSWORD=topsecret WALG_LIBSODIUM_KEY: "a b c", rest`,
			`RESTIC_PASSWORD=[redacted] WALG_LIBSODIUM_KEY: [redacted], rest`},
		{"an access key", "AWS_ACCESS_KEY_ID=AKIAEXAMPLE", "AWS_ACCESS_KEY_ID=[redacted]"},
		{"an assignment", "connect password=x9 host=db", "connect password=[redacted] host=db"},
		{"a bearer token", "Authorization: Bearer eyJhbGciOi.J9", "Authorization: Bearer [redacted]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := redact(tc.in, secrets); got != tc.want {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
		})
	}

	// Messages an operator needs in full.
	for _, msg := range []string{
		`couldn't find key RESTIC_PASSWORD in Secret tenant/creds`,
		`secret "creds" not found`,
		`Fatal: wrong password or no key found`,
		`InvalidAccessKeyId: The key does not exist in our records.`,
		`pods "arete-e2-x" is forbidden: exceeded quota: compute, requested: pods=1, used: pods=5, limited: pods=5`,
		`0/3 nodes are available: 3 Insufficient cpu.`,
		`Get "https://s3.example.com/backups/": dial tcp: connection refused`,
	} {
		if got := redact(msg, secrets); got != msg {
			t.Errorf("changed a harmless message:\n%s\n%s", msg, got)
		}
	}
}

func TestShorten(t *testing.T) {
	if got := shorten("one\n  two\tthree", 100); got != "one two three" {
		t.Errorf("got %q", got)
	}
	got := shorten(strings.Repeat("ä", 50), 11) // two bytes each: byte 11 is inside a character
	if !utf8.ValidString(got) || got != strings.Repeat("ä", 5)+"..." {
		t.Errorf("got %q", got)
	}
}

func TestLastLogLine(t *testing.T) {
	ctx := context.Background()
	br := jobTestRepository()
	creds := &corev1.Secret{Data: map[string][]byte{
		"AWS_ACCESS_KEY_ID": []byte("AKIAEXAMPLE"), "AWS_SECRET_ACCESS_KEY": []byte("wJalrXUtnFEMI"),
		"RESTIC_PASSWORD": []byte("correct horse battery"),
	}}
	creds.Name, creds.Namespace = "creds", jobTestNamespace

	t.Run("secrets are removed before the line is cut", func(t *testing.T) {
		r := jobTestReconciler(t, creds)
		// The password starts at byte 190, so cutting at 200 first would leave
		// its beginning in the message.
		logs := "ok\n" + strings.Repeat("x", 190) + "correct horse battery"
		got := r.lastLogLine(ctx, br, logs)
		if strings.Contains(got, "correct") {
			t.Errorf("part of a secret is left: %q", got)
		}
	})

	t.Run("without the Secret the output is withheld", func(t *testing.T) {
		r := jobTestReconciler(t)
		if got := r.lastLogLine(ctx, br, "password is correct horse battery"); strings.Contains(got, "horse") {
			t.Errorf("shown although arete could not check it: %q", got)
		}
	})
}
