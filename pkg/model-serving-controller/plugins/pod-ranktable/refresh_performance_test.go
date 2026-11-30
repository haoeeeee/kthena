/*
Copyright The Volcano Authors.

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

package podranktable

import (
	"github.com/stretchr/testify/require"
	"testing"
)

const refreshParser = `{{- $data := . | fromJson -}}
podName: {{ $data.pod_name | quote }}
serverId: {{ $data.server_id | quote }}
devices: []`

func TestRefreshParserAndRendererDoNotRetainPreviousMembers(t *testing.T) {
	tm := NewTemplateManager()
	parse := tm.podParser(refreshParser)
	_, err := parse("invalid", "192.0.2.1", "pod")
	require.Error(t, err)
	second, err := parse(`{"pod_name":"second","server_id":"server-2"}`, "192.0.2.2", "second")
	require.NoError(t, err)
	require.Equal(t, "second", second.PodName)
	require.Equal(t, "192.0.2.2", second.ServerId)
	render := tm.ranktableRenderer(`{"status":{{ .Status | quote }},"timestamp":{{ .Timestamp | quote }}}`)
	first, err := render(RanktableTemplateData{Status: "Initializing", Timestamp: "first"})
	require.NoError(t, err)
	next, err := render(RanktableTemplateData{Status: "Completed", Timestamp: "next"})
	require.NoError(t, err)
	require.JSONEq(t, `{"status":"Initializing","timestamp":"first"}`, first)
	require.JSONEq(t, `{"status":"Completed","timestamp":"next"}`, next)
}

func BenchmarkParserRefresh(b *testing.B) {
	const source = refreshParser
	const annotation = `{"pod_name":"pod","server_id":"server"}`
	tm := NewTemplateManager()
	b.Run("compile-per-member", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for member := 0; member < 16; member++ {
				if _, err := tm.ParsePodRanktable(source, annotation, "192.0.2.1", "pod"); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("compile-per-refresh", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			parse := tm.podParser(source)
			for member := 0; member < 16; member++ {
				if _, err := parse(annotation, "192.0.2.1", "pod"); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
