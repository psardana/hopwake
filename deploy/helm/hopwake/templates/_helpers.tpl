{{- define "hopwake.name" -}}{{ .Release.Name }}{{- end -}}
{{- define "hopwake.labels" -}}
app.kubernetes.io/name: hopwake
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}
{{- define "hopwake.select" -}}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}
{{- define "hopwake.image" -}}{{ .root.Values.image.registry }}/hopwake-{{ .cmd }}:{{ .root.Values.image.tag | default .root.Chart.AppVersion }}{{- end -}}
{{- define "hopwake.secret" -}}{{ .Values.existingSecret | default (printf "%s-secrets" .Release.Name) }}{{- end -}}
{{- define "hopwake.config" -}}{{ .Values.config.existingConfigMap | default (printf "%s-config" .Release.Name) }}{{- end -}}
{{/* The config volume: the chart's ConfigMap with config.files put back in
their folders (a ConfigMap's keys cannot hold a /), or an existing one as it is. */}}
{{- define "hopwake.configVolume" -}}
configMap:
  name: {{ include "hopwake.config" . }}
  {{- if and (not .Values.config.existingConfigMap) .Values.config.files }}
  items:
    - {key: rules.yaml, path: rules.yaml}
    - {key: access.yaml, path: access.yaml}
    - {key: fleet.txt, path: fleet.txt}
    {{- range $path, $_ := .Values.config.files }}
    - {key: {{ $path | replace "/" "__" | quote }}, path: {{ $path | quote }}}
    {{- end }}
  {{- end }}
{{- end -}}
{{- define "hopwake.clickhouse" -}}
{{- if .Values.clickhouse.enabled -}}{{ .Release.Name }}-clickhouse:9000{{- else -}}{{ required "clickhouse.externalAddress is needed when clickhouse.enabled is false" .Values.clickhouse.externalAddress }}{{- end -}}
{{- end -}}
