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
{{ .Values.storage.accessMode | default (ternary "ReadWriteMany" "ReadWriteOncePod" (gt (int .Values.replicas) 1)) }}
{{- end -}}

{{- define "grauri.secret" -}}
{{ .Values.existingSecret | default .Release.Name }}
{{- end -}}
