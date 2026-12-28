{{- define "grauri.selector" -}}
app.kubernetes.io/name: grauri
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "grauri.tag" -}}
{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{- define "grauri.labels" -}}
{{ include "grauri.selector" . }}
app.kubernetes.io/version: {{ include "grauri.tag" . | replace "+" "_" | trunc 63 | trimSuffix "-" | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{- define "grauri.accessMode" -}}
{{ .Values.storage.accessMode | default (ternary "ReadWriteOnce" (ternary "ReadWriteMany" "ReadWriteOncePod" (gt (int .Values.replicas) 1)) .Values.storage.perPod) }}
{{- end -}}

{{- /* Every pod by its fixed name, for each other. */ -}}
{{- define "grauri.group" -}}
{{- $all := list }}
{{- range $i := until (int .Values.replicas) }}
{{- $all = append $all (printf "%s-%d.%s-pods.%s.svc:6333" $.Release.Name $i $.Release.Name $.Release.Namespace) }}
{{- end }}
{{- join "," $all }}
{{- end -}}

{{- define "grauri.secret" -}}
{{ .Values.existingSecret | default .Release.Name }}
{{- end -}}
