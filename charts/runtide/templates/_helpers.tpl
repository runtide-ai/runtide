{{/*
Expand the name of the chart.
*/}}
{{- define "runtide.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "runtide.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "runtide.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "runtide.labels" -}}
helm.sh/chart: {{ include "runtide.chart" . }}
app.kubernetes.io/name: {{ include "runtide.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "runtide.selectorLabels" -}}
app.kubernetes.io/name: {{ include "runtide.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "runtide.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "runtide.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "runtide.secretName" -}}
{{- if .Values.secrets.create -}}
{{- printf "%s-secrets" (include "runtide.fullname" .) -}}
{{- else -}}
{{- .Values.secrets.existingSecret -}}
{{- end -}}
{{- end -}}

{{- define "runtide.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}
{{- end -}}

{{- define "runtide.imagePullSecrets" -}}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
{{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/*
Fail fast at render time when the production profile is combined with values the
binaries reject at startup. Keep this check equivalent to the server/worker
production guards documented in docs/helm.md.
*/}}
{{- define "runtide.validateValues" -}}
{{- if and .Values.migrations.enabled .Values.secrets.create -}}
{{- fail "migrations.enabled=true requires an externally managed Secret (secrets.create=false); the pre-install/pre-upgrade hook reads MA_DATABASE_URL and MA_DATABASE_MIGRATE_URL through secretKeyRef before release resources exist" -}}
{{- end -}}
{{- if eq .Values.deploymentProfile "production" -}}
{{- if ne .Values.server.kms.provider "vault" -}}
{{- fail "deploymentProfile=production requires server.kms.provider=vault" -}}
{{- end -}}
{{- if not (hasPrefix "https://" .Values.server.kms.vault.address) -}}
{{- fail "deploymentProfile=production requires server.kms.vault.address to use https" -}}
{{- end -}}
{{- if ne .Values.server.blob.backend "s3" -}}
{{- fail "deploymentProfile=production requires server.blob.backend=s3" -}}
{{- end -}}
{{- if not (hasPrefix "https://" .Values.server.blob.s3.endpoint) -}}
{{- fail "deploymentProfile=production requires server.blob.s3.endpoint to use https" -}}
{{- end -}}
{{- if .Values.server.autoMigrate -}}
{{- fail "deploymentProfile=production requires server.autoMigrate=false; run migrations with migrations.enabled or a pre-deploy Job" -}}
{{- end -}}
{{- if not (hasPrefix "https://" .Values.server.publicBaseUrl) -}}
{{- fail "deploymentProfile=production requires server.publicBaseUrl to use https" -}}
{{- end -}}
{{- if and .Values.server.enrollmentBaseUrl (not (hasPrefix "https://" .Values.server.enrollmentBaseUrl)) -}}
{{- fail "deploymentProfile=production requires server.enrollmentBaseUrl to use https" -}}
{{- end -}}
{{- if not (hasPrefix "https://" .Values.server.model.anthropicBaseUrl) -}}
{{- fail "deploymentProfile=production requires server.model.anthropicBaseUrl to use https" -}}
{{- end -}}
{{- if and .Values.server.oidc.issuer (not (hasPrefix "https://" .Values.server.oidc.issuer)) -}}
{{- fail "deploymentProfile=production requires server.oidc.issuer to use https" -}}
{{- end -}}
{{- if and .Values.server.oidc.jwksUri (not (hasPrefix "https://" .Values.server.oidc.jwksUri)) -}}
{{- fail "deploymentProfile=production requires server.oidc.jwksUri to use https" -}}
{{- end -}}
{{- if and .Values.server.observability.otelExporterOtlpEndpoint (not (hasPrefix "https://" .Values.server.observability.otelExporterOtlpEndpoint)) -}}
{{- fail "deploymentProfile=production requires server.observability.otelExporterOtlpEndpoint to use https" -}}
{{- end -}}
{{- if and .Values.server.web.searchEndpoint (not (hasPrefix "https://" .Values.server.web.searchEndpoint)) -}}
{{- fail "deploymentProfile=production requires server.web.searchEndpoint to use https" -}}
{{- end -}}
{{- if not (has .Values.worker.sandbox.provider (list "container" "kubernetes")) -}}
{{- fail "deploymentProfile=production requires worker.sandbox.provider=container or kubernetes" -}}
{{- end -}}
{{- if and (eq .Values.worker.sandbox.provider "kubernetes") (not (hasPrefix "https://" .Values.worker.sandbox.kubernetes.apiUrl)) -}}
{{- fail "deploymentProfile=production requires worker.sandbox.kubernetes.apiUrl to use https" -}}
{{- end -}}
{{- if not (hasPrefix "https://" .Values.worker.serverUrl) -}}
{{- fail "deploymentProfile=production requires worker.serverUrl to use https" -}}
{{- end -}}
{{- if .Values.worker.sandbox.container.egressAllowHttp -}}
{{- fail "deploymentProfile=production rejects worker.sandbox.container.egressAllowHttp=true (plaintext HTTP proxying is development-only)" -}}
{{- end -}}
{{- end -}}
{{- if and (eq .Values.worker.sandbox.container.egress "proxied") (not .Values.worker.sandbox.container.egressHostGatewayFirewallAcknowledged) -}}
{{- fail "worker.sandbox.container.egress=proxied requires worker.sandbox.container.egressHostGatewayFirewallAcknowledged=true after enforcing the host/network firewall prerequisite (docs/adr/0042-proxied-egress-host-firewall-prerequisite.md)" -}}
{{- end -}}
{{- if .Values.worker.workerId -}}
{{- $workerMaxReplicas := int .Values.worker.replicaCount -}}
{{- if .Values.worker.autoscaling.enabled -}}
{{- $workerMaxReplicas = int .Values.worker.autoscaling.maxReplicas -}}
{{- end -}}
{{- if gt $workerMaxReplicas 1 -}}
{{- fail "worker.workerId is a fixed identity and requires exactly one live worker (worker.replicaCount=1 and autoscaling disabled or maxReplicas=1); multiple live workers must not share an identity" -}}
{{- end -}}
{{- $strategy := .Values.worker.strategy -}}
{{- $surgeFree := false -}}
{{- if $strategy -}}
{{- $strategyType := $strategy.type | default "RollingUpdate" -}}
{{- if eq $strategyType "Recreate" -}}
{{- $surgeFree = true -}}
{{- else if eq $strategyType "RollingUpdate" -}}
{{- $rolling := dict -}}
{{- if hasKey $strategy "rollingUpdate" -}}
{{- $rolling = $strategy.rollingUpdate | default dict -}}
{{- end -}}
{{- $maxSurgeStr := "" -}}
{{- if hasKey $rolling "maxSurge" -}}
{{- $maxSurgeStr = toString $rolling.maxSurge -}}
{{- end -}}
{{- if eq $maxSurgeStr "0" -}}
{{- $surgeFree = true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not $surgeFree -}}
{{- fail "worker.workerId is a fixed identity and the worker Deployment strategy can run a new pod while the old pod is still live (default RollingUpdate with maxSurge > 0); both pods would share MA_WORKER_ID and the new pod's startup reconciliation would delete the old pod's in-use session containers; set worker.strategy.type=Recreate, or worker.strategy.rollingUpdate.maxSurge=0 with maxUnavailable at least 1" -}}
{{- end -}}
{{- end -}}
{{- if eq .Values.worker.sandbox.provider "kubernetes" -}}
{{- if not .Values.worker.sandbox.kubernetes.namespace -}}
{{- fail "worker.sandbox.provider=kubernetes requires worker.sandbox.kubernetes.namespace" -}}
{{- end -}}
{{- if not .Values.worker.sandbox.kubernetes.image -}}
{{- fail "worker.sandbox.provider=kubernetes requires worker.sandbox.kubernetes.image" -}}
{{- end -}}
{{- if eq .Values.worker.sandbox.container.egress "proxied" -}}
{{- fail "worker.sandbox.provider=kubernetes supports egress=none only; proxied egress requires the container sandbox provider" -}}
{{- end -}}
{{- if not .Values.worker.sandbox.kubernetes.quotaEnforcementAcknowledged -}}
{{- fail "worker.sandbox.provider=kubernetes requires worker.sandbox.kubernetes.quotaEnforcementAcknowledged=true after enforcing per-Pod PID/disk quota and NetworkPolicy controls (docs/adr/0043-kubernetes-pod-sandbox-backend.md)" -}}
{{- end -}}
{{- $kubeVolumeType := .Values.worker.sandbox.kubernetes.workVolumeType -}}
{{- $kubeVolumeName := .Values.worker.sandbox.kubernetes.workVolumeName -}}
{{- if not (has $kubeVolumeType (list "pvc" "hostPath")) -}}
{{- fail "worker.sandbox.kubernetes.workVolumeType must be pvc or hostPath" -}}
{{- end -}}
{{- if not $kubeVolumeName -}}
{{- fail "worker.sandbox.kubernetes.workVolumeName is required" -}}
{{- end -}}
{{- if eq $kubeVolumeType "pvc" -}}
{{- if ne .Values.worker.workRootVolume.type "pvc" -}}
{{- fail "worker.sandbox.kubernetes workVolumeType=pvc requires worker.workRootVolume.type=pvc" -}}
{{- end -}}
{{- if ne .Values.worker.workRootVolume.claimName $kubeVolumeName -}}
{{- fail "worker.sandbox.kubernetes.workVolumeName must equal worker.workRootVolume.claimName" -}}
{{- end -}}
{{- else -}}
{{- if ne .Values.worker.workRootVolume.type "hostPath" -}}
{{- fail "worker.sandbox.kubernetes workVolumeType=hostPath requires worker.workRootVolume.type=hostPath" -}}
{{- end -}}
{{- if ne .Values.worker.workRootVolume.hostPath .Values.worker.workRoot -}}
{{- fail "worker.sandbox.provider=kubernetes with workVolumeType=hostPath requires worker.workRootVolume.hostPath to equal worker.workRoot" -}}
{{- end -}}
{{- if ne $kubeVolumeName .Values.worker.workRoot -}}
{{- fail "worker.sandbox.kubernetes.workVolumeName must equal worker.workRoot for hostPath workVolumeType" -}}
{{- end -}}
{{- if ne .Values.worker.workRootVolume.hostPathType "Directory" -}}
{{- fail "worker.sandbox.provider=kubernetes with workVolumeType=hostPath requires worker.workRootVolume.hostPathType=Directory on a pre-created host directory" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and (eq .Values.worker.sandbox.provider "container") (eq .Values.worker.sandbox.container.runtime "docker") -}}
{{- if not .Values.worker.runtimeSocket.enabled -}}
{{- fail "worker.sandbox.provider=container with runtime=docker requires worker.runtimeSocket.enabled=true" -}}
{{- end -}}
{{- end -}}
{{- if .Values.worker.runtimeSocket.enabled -}}
{{- if ne .Values.worker.workRootVolume.type "hostPath" -}}
{{- fail "worker.runtimeSocket.enabled=true requires worker.workRootVolume.type=hostPath so the host runtime daemon resolves the same work root" -}}
{{- end -}}
{{- if ne .Values.worker.workRootVolume.hostPath .Values.worker.workRoot -}}
{{- fail "worker.runtimeSocket.enabled=true requires worker.workRootVolume.hostPath to equal worker.workRoot" -}}
{{- end -}}
{{- if ne .Values.worker.workRootVolume.hostPathType "Directory" -}}
{{- fail "worker.runtimeSocket.enabled=true requires worker.workRootVolume.hostPathType=Directory on a pre-created host directory owned by the worker UID/GID (fsGroup does not apply to hostPath)" -}}
{{- end -}}
{{- end -}}
{{- if not (has .Values.worker.workRootVolume.type (list "emptyDir" "hostPath" "pvc")) -}}
{{- fail "worker.workRootVolume.type must be emptyDir, hostPath, or pvc" -}}
{{- end -}}
{{- range $component := list "server" "worker" -}}
{{- $componentValues := index $.Values $component -}}
{{- $autoscaling := $componentValues.autoscaling -}}
{{- if $autoscaling.enabled -}}
{{- if lt (int $autoscaling.minReplicas) 1 -}}
{{- fail (printf "%s.autoscaling.minReplicas must be at least 1" $component) -}}
{{- end -}}
{{- if lt (int $autoscaling.maxReplicas) (int $autoscaling.minReplicas) -}}
{{- fail (printf "%s.autoscaling.maxReplicas must be greater than or equal to minReplicas" $component) -}}
{{- end -}}
{{- if not (or $autoscaling.targetCPUUtilizationPercentage $autoscaling.targetMemoryUtilizationPercentage) -}}
{{- fail (printf "%s.autoscaling requires targetCPUUtilizationPercentage or targetMemoryUtilizationPercentage when enabled" $component) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and .Values.monitoring.podMonitor.enabled (not .Values.worker.probe.enabled) -}}
{{- fail "monitoring.podMonitor.enabled=true requires worker.probe.enabled=true so the metrics container port exists" -}}
{{- end -}}
{{- if .Values.worker.probe.enabled -}}
{{- $probePort := int .Values.worker.probe.port -}}
{{- if or (lt $probePort 1) (gt $probePort 65535) -}}
{{- fail "worker.probe.port must be between 1 and 65535" -}}
{{- end -}}
{{- if not .Values.worker.probe.bindHost -}}
{{- fail "worker.probe.bindHost must not be empty when worker.probe.enabled=true" -}}
{{- end -}}
{{- end -}}
{{- if and .Values.monitoring.serviceMonitor.enabled .Values.networkPolicy.enabled (empty .Values.networkPolicy.server.metricsIngressFrom) -}}
{{- fail "monitoring.serviceMonitor.enabled=true with networkPolicy.enabled=true requires networkPolicy.server.metricsIngressFrom to admit the Prometheus scraper to the server port" -}}
{{- end -}}
{{- if and .Values.monitoring.podMonitor.enabled .Values.networkPolicy.enabled (empty .Values.networkPolicy.worker.probeIngressFrom) -}}
{{- fail "monitoring.podMonitor.enabled=true with networkPolicy.enabled=true requires networkPolicy.worker.probeIngressFrom to admit the Prometheus scraper to the worker probe port" -}}
{{- end -}}
{{- $externalPolicy := .Values.server.service.externalTrafficPolicy -}}
{{- if $externalPolicy -}}
{{- if not (has $externalPolicy (list "Cluster" "Local")) -}}
{{- fail "server.service.externalTrafficPolicy must be Cluster or Local" -}}
{{- end -}}
{{- if not (has .Values.server.service.type (list "NodePort" "LoadBalancer")) -}}
{{- fail "server.service.externalTrafficPolicy requires server.service.type NodePort or LoadBalancer" -}}
{{- end -}}
{{- end -}}
{{- end -}}
