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
{{- define "hopwake.clickhouse" -}}
{{- if .Values.clickhouse.enabled -}}{{ .Release.Name }}-clickhouse:9000{{- else -}}{{ required "clickhouse.externalAddress is needed when clickhouse.enabled is false" .Values.clickhouse.externalAddress }}{{- end -}}
{{- end -}}
