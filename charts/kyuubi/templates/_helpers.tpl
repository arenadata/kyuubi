{{/*
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/}}

{{/*
A comma separated string of enabled frontend protocols, e.g. "THRIFT_BINARY,THRIFT_HTTP".
Spark Connect uses a local SQLite metadata store in ZooKeeper mode.
For details, see 'kyuubi.frontend.protocols': https://kyuubi.readthedocs.io/en/master/configuration/settings.html#frontend
*/}}
{{- define "kyuubi.frontend.protocols" -}}
  {{- if .Values.server.sparkConnect.enabled }}
    {{- if ne .Values.discovery.mode "zookeeper" }}
      {{- fail "server.sparkConnect requires discovery.mode=zookeeper" }}
    {{- end }}
    {{- if ne (toString .Values.replicaCount) "1" }}
      {{- fail "SQLite requires replicaCount=1" }}
    {{- end }}
  {{- end }}
  {{- $protocols := list }}
  {{- range $name, $frontend := .Values.server }}
    {{- if not (has $name (list "sparkConnect" "thriftBinary" "thriftHttp" "mysql")) }}
      {{- fail (printf "server.%s: unsupported frontend" $name) }}
    {{- end }}
    {{- if $frontend.enabled }}
      {{- $protocols = $name | snakecase | upper | append $protocols }}
    {{- end }}
  {{- end }}
  {{- if not $protocols }}
    {{ fail "At least one frontend protocol must be enabled!" }}
  {{- end }}
  {{- $protocols |  join "," }}
{{- end }}

{{/*
The name of the first enabled frontend's port: what the probes knock on.
*/}}
{{- define "kyuubi.probePort" -}}
  {{- $port := "" }}
  {{- range $name := list "sparkConnect" "thriftBinary" "thriftHttp" "mysql" }}
    {{- $frontend := get $.Values.server $name }}
    {{- if and (not $port) $frontend $frontend.enabled }}
      {{- $port = $name | kebabcase }}
    {{- end }}
  {{- end }}
  {{- $port }}
{{- end }}

{{/*
Kubernetes discovery watches the configured namespaces. ZooKeeper mode
scopes Spark permissions to the release namespace.
*/}}
{{- define "kyuubi.discovery.kubernetes.namespaces" -}}
  {{- if eq .Values.discovery.mode "zookeeper" }}
    {{- .Release.Namespace }}
  {{- else }}
    {{- .Values.discovery.kubernetes.namespaces | default (list .Release.Namespace) | uniq | join "," }}
  {{- end }}
{{- end }}

{{- define "kyuubi.sparkRules" -}}
- apiGroups: [""]
  resources: ["pods", "services", "configmaps"]
  verbs: ["create", "get", "list", "watch", "patch", "update", "delete"{{ if eq . "driver" }}, "deletecollection"{{ end }}]
{{- end }}

{{/*
Whether Prometheus metrics are served.
*/}}
{{- define "kyuubi.prometheus.enabled" -}}
  {{- if and .Values.metrics.enabled (.Values.metrics.reporters | nospace | splitList "," | has "PROMETHEUS") }}true{{- end }}
{{- end }}

{{/*
kyuubi-defaults.conf. The chart owns discovery settings; kyuubiConf.defaults is
appended after it and may override anything else. The plugin reads its settings from this file,
not from the command line, so they cannot go into args.
*/}}
{{- define "kyuubi.defaults" -}}
{{- range $key := list "namespaces" "labelSelector" "annotationPrefix" }}
  {{- if hasKey $.Values.discovery $key }}
    {{- fail (printf "Move discovery.%s to discovery.kubernetes.%s" $key $key) }}
  {{- end }}
{{- end }}
{{- $mode := .Values.discovery.mode }}
{{- if not (has $mode (list "kubernetes" "zookeeper")) }}
  {{- fail "discovery.mode must be kubernetes or zookeeper" }}
{{- end }}
{{- $owned := list "kyuubi.frontend.protocols" "kyuubi.ha.addresses" "kyuubi.ha.client.class" "kyuubi.session.conf.advisor" "kyuubi.plugin.kubernetes.namespaces" }}
{{- if eq $mode "zookeeper" }}
  {{- $owned = append $owned "kyuubi.kubernetes.namespace" }}
  {{- if .Values.rbac.create }}
    {{- $owned = append $owned "spark.kubernetes.namespace" }}
    {{- $owned = append $owned "spark.kubernetes.authenticate.driver.serviceAccountName" }}
  {{- end }}
{{- end }}
{{- if .Values.server.sparkConnect.enabled }}
  {{- $owned = concat $owned (list "kyuubi.frontend.spark.connect.bind.port" "kyuubi.metadata.store.jdbc.database.type" "kyuubi.metadata.store.jdbc.database.schema.init" "kyuubi.metadata.store.jdbc.url") }}
{{- end }}
{{- range $key := $owned }}
  {{- if regexMatch (printf "(?m)^\\s*%s\\s*[=:\\s]" (replace "." "\\." $key)) ($.Values.kyuubiConf.defaults | default "") }}
    {{- fail (printf "kyuubiConf.defaults sets %s, which the chart owns" $key) }}
  {{- end }}
{{- end -}}
# Rendered by the chart.
kyuubi.frontend.protocols={{ include "kyuubi.frontend.protocols" . }}
kyuubi.frontend.connection.url.use.hostname=false
kyuubi.frontend.thrift.binary.bind.port={{ .Values.server.thriftBinary.port }}
kyuubi.frontend.thrift.http.bind.port={{ .Values.server.thriftHttp.port }}
kyuubi.frontend.mysql.bind.port={{ .Values.server.mysql.port }}

{{ if eq $mode "zookeeper" -}}
kyuubi.ha.addresses={{ required "Set discovery.zookeeper.addresses" (trim .Values.discovery.zookeeper.addresses) }}
kyuubi.ha.client.class=org.apache.kyuubi.ha.client.zookeeper.ZookeeperDiscoveryClient
kyuubi.kubernetes.namespace={{ .Release.Namespace }}
kyuubi.kubernetes.spark.cleanupTerminatedDriverPod.kind=ALL
{{- if .Values.rbac.create }}
spark.kubernetes.namespace={{ .Release.Namespace }}
spark.kubernetes.authenticate.driver.serviceAccountName={{ $.Release.Name }}-driver
{{- end }}
{{- if .Values.server.sparkConnect.enabled }}
kyuubi.frontend.spark.connect.bind.port={{ .Values.server.sparkConnect.port }}
kyuubi.metadata.store.jdbc.database.type=SQLITE
kyuubi.metadata.store.jdbc.database.schema.init=true
kyuubi.metadata.store.jdbc.url=jdbc:sqlite:{{ .Values.server.sparkConnect.sqliteDir }}/metadata.db
{{- end }}
{{- else -}}
# The plugin in place of ZooKeeper. The address is any value: empty starts an embedded one.
kyuubi.ha.addresses=kubernetes
kyuubi.ha.client.class=org.apache.kyuubi.plugin.kubernetes.KubernetesDiscoveryClient

# Engine profiles, and where their engines run, from the Services.
kyuubi.session.conf.advisor=org.apache.kyuubi.plugin.kubernetes.ClusterProfileAdvisor
kyuubi.plugin.kubernetes.namespaces={{ include "kyuubi.discovery.kubernetes.namespaces" . }}
kyuubi.plugin.kubernetes.labelSelector={{ .Values.discovery.kubernetes.labelSelector }}
kyuubi.plugin.kubernetes.annotationPrefix={{ .Values.discovery.kubernetes.annotationPrefix }}
# Profile names are resolved before the advisor runs; the Services' are unknown to the server.
kyuubi.engine.profiles.unknown.strategy=LOG
# Engines run by operators are shared by every user.
kyuubi.engine.share.level={{ .Values.engine.shareLevel }}
{{- end }}

kyuubi.metrics.enabled={{ .Values.metrics.enabled }}
kyuubi.metrics.reporters={{ .Values.metrics.reporters }}
kyuubi.metrics.prometheus.port={{ .Values.metrics.prometheusPort }}
{{- with .Values.kyuubiConf.defaults }}

# kyuubiConf.defaults
{{ tpl . $ }}
{{- end }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "kyuubi.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/*
Common labels
*/}}
{{- define "kyuubi.labels" -}}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{ include "kyuubi.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}
