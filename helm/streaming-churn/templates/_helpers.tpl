{{- define "streaming-churn.labels" -}}
app: streaming-churn
app.kubernetes.io/name: streaming-churn
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end -}}
