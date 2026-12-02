{{- define "kubeoperator.runbookActionsEnabled" -}}
{{- $config := default dict .Values.runbookActions -}}
{{- if not (kindIs "map" $config) -}}
{{- fail "runbookActions must be a mapping" -}}
{{- end -}}
{{- $enabled := dig "enabled" false $config -}}
{{- if not (kindIs "bool" $enabled) -}}
{{- fail "runbookActions.enabled must be a boolean" -}}
{{- end -}}
{{- if $enabled -}}true{{- end -}}
{{- end -}}
