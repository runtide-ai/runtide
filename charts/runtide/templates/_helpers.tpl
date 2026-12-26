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

{{- define "runtide.launcherImage" -}}
{{- $repository := .Values.launcher.image.repository | default .Values.image.repository -}}
{{- $digest := .Values.launcher.image.digest | default .Values.image.digest -}}
{{- if $digest -}}
{{- printf "%s@%s" $repository $digest -}}
{{- else -}}
{{- $tag := .Values.launcher.image.tag | default .Values.image.tag | default .Chart.AppVersion -}}
{{- printf "%s:%s" $repository $tag -}}
{{- end -}}
{{- end -}}

{{- define "runtide.launcherImagePullPolicy" -}}
{{- .Values.launcher.image.pullPolicy | default .Values.image.pullPolicy -}}
{{- end -}}

{{- define "runtide.launcherApiUrl" -}}
{{- .Values.launcher.apiUrl | default .Values.server.publicBaseUrl -}}
{{- end -}}

{{- define "runtide.launcherProbeAddr" -}}
{{- if .Values.launcher.probeAddr -}}
{{- .Values.launcher.probeAddr -}}
{{- else -}}
{{- $host := printf "%v" .Values.launcher.probe.bindHost -}}
{{- if and (contains ":" $host) (not (hasPrefix "[" $host)) -}}
{{- $host = printf "[%s]" $host -}}
{{- end -}}
{{- printf "%s:%v" $host .Values.launcher.probe.port -}}
{{- end -}}
{{- end -}}

{{- define "runtide.tomlInlineTable" -}}
{{- $table := . -}}
{{- $items := list -}}
{{- range $key := keys $table | sortAlpha -}}
{{- $items = append $items (printf "%s = %s" ($key | toJson) (index $table $key | toJson)) -}}
{{- end -}}
{{- printf "{ %s }" (join ", " $items) -}}
{{- end -}}

{{- define "runtide.validateBool" -}}
{{- if not (kindIs "bool" .value) -}}
{{- fail (printf "%s must be true or false, got %q (%s)" .name (printf "%v" .value) (kindOf .value)) -}}
{{- end -}}
{{- end -}}

{{- define "runtide.validateInt" -}}
{{- $name := .name -}}
{{- $value := .value -}}
{{- $kind := kindOf $value -}}
{{- if not (has $kind (list "int" "int64" "float64" "float32" "uint" "uint64" "uint32")) -}}
{{- fail (printf "%s must be an integer, got %q (%s)" $name (printf "%v" $value) $kind) -}}
{{- end -}}
{{- $number := float64 $value -}}
{{- if ne $number (floor $number) -}}
{{- fail (printf "%s must be an integer, got %v" $name $value) -}}
{{- end -}}
{{- $int := int64 $number -}}
{{- if lt $int (int64 .min) -}}
{{- fail (printf "%s must be at least %d, got %d" $name (int64 .min) $int) -}}
{{- end -}}
{{- if gt $int (int64 .max) -}}
{{- fail (printf "%s must be at most %d, got %d" $name (int64 .max) $int) -}}
{{- end -}}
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
{{- if not (has .Values.server.isolationProfile (list "workspace_shared" "owner_scoped" "owner_scoped_strict")) -}}
{{- fail "server.isolationProfile must be workspace_shared, owner_scoped, or owner_scoped_strict" -}}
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
{{- $wl := .Values.server.workerLaunch -}}
{{- include "runtide.validateBool" (dict "name" "server.workerLaunch.enabled" "value" $wl.enabled) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.maxActivePerWorkspace" "value" $wl.maxActivePerWorkspace "min" 0 "max" 2147483647) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.globalCap" "value" $wl.globalCap "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.queueCap" "value" $wl.queueCap "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.failureThreshold" "value" $wl.failureThreshold "min" 1 "max" 2147483647) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.backoffInitialMs" "value" $wl.backoffInitialMs "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.backoffMaxMs" "value" $wl.backoffMaxMs "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.leaseSeconds" "value" $wl.leaseSeconds "min" 15 "max" 900) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.presenceTimeoutSeconds" "value" $wl.presenceTimeoutSeconds "min" 1 "max" 900) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.sweepSeconds" "value" $wl.sweepSeconds "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.sweepBatch" "value" $wl.sweepBatch "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.changeLimitPerMinute" "value" $wl.changeLimitPerMinute "min" 1 "max" 2147483647) -}}
{{- include "runtide.validateInt" (dict "name" "server.workerLaunch.historyRetentionDays" "value" $wl.historyRetentionDays "min" 1 "max" 9223372036854775807) -}}
{{- $leaseSeconds := int $wl.leaseSeconds -}}
{{- if lt (int $wl.backoffMaxMs) (int $wl.backoffInitialMs) -}}
{{- fail "server.workerLaunch.backoffMaxMs must be at least server.workerLaunch.backoffInitialMs" -}}
{{- end -}}
{{- if lt $leaseSeconds (mul (int $wl.presenceTimeoutSeconds) 2) -}}
{{- fail "server.workerLaunch.leaseSeconds must be at least 2 * server.workerLaunch.presenceTimeoutSeconds" -}}
{{- end -}}
{{- if not (regexMatch "^[a-z0-9][a-z0-9._-]{0,63}$" ($wl.defaultProfile | default "")) -}}
{{- fail "server.workerLaunch.defaultProfile must match ^[a-z0-9][a-z0-9._-]{0,63}$" -}}
{{- end -}}
{{- if not (hasPrefix "/" ($wl.credentialFile | default "")) -}}
{{- fail "server.workerLaunch.credentialFile must be an absolute path" -}}
{{- end -}}
{{- if empty $wl.credentialSecret.key -}}
{{- fail "server.workerLaunch.credentialSecret.key must not be empty" -}}
{{- end -}}
{{- if $wl.enabled -}}
{{- if empty .Values.server.podSecurityContext.fsGroup -}}
{{- fail "server.workerLaunch.enabled=true requires server.podSecurityContext.fsGroup so the non-root server UID can read the init-copied 0400 launcher credential file" -}}
{{- end -}}
{{- if and (empty $wl.credentialSecret.name) (empty .Values.secrets.existingSecret) (not .Values.secrets.create) -}}
{{- fail "server.workerLaunch.enabled=true requires server.workerLaunch.credentialSecret.name, secrets.existingSecret, or secrets.create=true" -}}
{{- end -}}
{{- if and .Values.secrets.create (empty $wl.credentialSecret.name) (empty (index .Values.secrets.values $wl.credentialSecret.key)) -}}
{{- fail (printf "secrets.values.%s must be set to the launcher credential when server.workerLaunch.enabled=true and the chart Secret is used" $wl.credentialSecret.key) -}}
{{- end -}}
{{- end -}}
{{- $launcher := .Values.launcher -}}
{{- include "runtide.validateBool" (dict "name" "launcher.enabled" "value" $launcher.enabled) -}}
{{- include "runtide.validateBool" (dict "name" "launcher.probe.enabled" "value" $launcher.probe.enabled) -}}
{{- include "runtide.validateBool" (dict "name" "launcher.probe.startup.enabled" "value" $launcher.probe.startup.enabled) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.replicaCount" "value" $launcher.replicaCount "min" 1 "max" 2147483647) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.reconcileSeconds" "value" $launcher.reconcileSeconds "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.claimBatch" "value" $launcher.claimBatch "min" 1 "max" 8) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.maxConcurrent" "value" $launcher.maxConcurrent "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.onlineTimeoutSeconds" "value" $launcher.onlineTimeoutSeconds "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.reaperBatch" "value" $launcher.reaperBatch "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.shutdownGraceSeconds" "value" $launcher.shutdownGraceSeconds "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.port" "value" $launcher.probe.port "min" 1 "max" 65535) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.startup.failureThreshold" "value" $launcher.probe.startup.failureThreshold "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.startup.periodSeconds" "value" $launcher.probe.startup.periodSeconds "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.liveness.initialDelaySeconds" "value" $launcher.probe.liveness.initialDelaySeconds "min" 0 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.liveness.periodSeconds" "value" $launcher.probe.liveness.periodSeconds "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.liveness.timeoutSeconds" "value" $launcher.probe.liveness.timeoutSeconds "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.liveness.failureThreshold" "value" $launcher.probe.liveness.failureThreshold "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.readiness.initialDelaySeconds" "value" $launcher.probe.readiness.initialDelaySeconds "min" 0 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.readiness.periodSeconds" "value" $launcher.probe.readiness.periodSeconds "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.readiness.timeoutSeconds" "value" $launcher.probe.readiness.timeoutSeconds "min" 1 "max" 9223372036854775807) -}}
{{- include "runtide.validateInt" (dict "name" "launcher.probe.readiness.failureThreshold" "value" $launcher.probe.readiness.failureThreshold "min" 1 "max" 9223372036854775807) -}}
{{- if not (kindIs "slice" $launcher.profiles) -}}
{{- fail "launcher.profiles must be a list" -}}
{{- end -}}
{{- if $launcher.enabled -}}
{{- if not $wl.enabled -}}
{{- fail "launcher.enabled=true requires server.workerLaunch.enabled=true" -}}
{{- end -}}
{{- if not (hasPrefix "/" ($launcher.configFile | default "")) -}}
{{- fail "launcher.configFile must be an absolute path" -}}
{{- end -}}
{{- if not (hasPrefix "/" ($launcher.credentialFile | default "")) -}}
{{- fail "launcher.credentialFile must be an absolute path" -}}
{{- end -}}
{{- if not (hasPrefix "/" ($launcher.workRoot | default "")) -}}
{{- fail "launcher.workRoot must be an absolute path" -}}
{{- end -}}
{{- if not (hasPrefix "/" ($launcher.workerBinary | default "")) -}}
{{- fail "launcher.workerBinary must be an absolute path" -}}
{{- end -}}
{{- if empty $launcher.credentialSecret.key -}}
{{- fail "launcher.credentialSecret.key must not be empty" -}}
{{- end -}}
{{- if empty .Values.launcher.podSecurityContext.fsGroup -}}
{{- fail "launcher.enabled=true requires launcher.podSecurityContext.fsGroup so the non-root launcher UID can read the init-copied 0400 credential file" -}}
{{- end -}}
{{- if not (has (printf "%v" $launcher.workRootVolume.type) (list "emptyDir" "hostPath" "pvc")) -}}
{{- fail "launcher.workRootVolume.type must be emptyDir, hostPath, or pvc" -}}
{{- end -}}
{{- if eq $launcher.workRootVolume.type "hostPath" -}}
{{- if ne $launcher.workRootVolume.hostPath $launcher.workRoot -}}
{{- fail "launcher.workRootVolume.hostPath must equal launcher.workRoot" -}}
{{- end -}}
{{- if ne $launcher.workRootVolume.hostPathType "Directory" -}}
{{- fail "launcher.workRootVolume.hostPathType must be Directory for a pre-created host directory owned by UID/GID 10001" -}}
{{- end -}}
{{- else if eq $launcher.workRootVolume.type "pvc" -}}
{{- if empty $launcher.workRootVolume.claimName -}}
{{- fail "launcher.workRootVolume.claimName is required when launcher.workRootVolume.type=pvc" -}}
{{- end -}}
{{- end -}}
{{- if not (regexMatch "^[a-z0-9][a-z0-9._-]{0,63}$" ($launcher.defaultProfile | default "")) -}}
{{- fail "launcher.defaultProfile must match ^[a-z0-9][a-z0-9._-]{0,63}$" -}}
{{- end -}}
{{- $apiUrl := include "runtide.launcherApiUrl" . | trim -}}
{{- if not $apiUrl -}}
{{- fail "launcher.enabled=true requires launcher.apiUrl or server.publicBaseUrl" -}}
{{- end -}}
{{- if eq .Values.deploymentProfile "production" -}}
{{- if empty .Values.launcher.apiUrl -}}
{{- fail "deploymentProfile=production with launcher.enabled=true requires launcher.apiUrl to be set explicitly to a private HTTPS route or gateway that forwards only /internal/launcher/** to the server Service; the chart does not create this route, server.publicBaseUrl is the public Ingress host and must not expose it, and server /healthz does not prove launcher reachability" -}}
{{- end -}}
{{- if not (hasPrefix "https://" $apiUrl) -}}
{{- fail "deploymentProfile=production requires launcher.apiUrl to use https; the launcher rejects non-loopback http" -}}
{{- end -}}
{{- else -}}
{{- if and (not (hasPrefix "https://" $apiUrl)) (not (hasPrefix "http://127." $apiUrl)) (not (hasPrefix "http://localhost" $apiUrl)) (not (hasPrefix "http://[::1]" $apiUrl)) -}}
{{- fail "launcher.apiUrl must use https unless the host is loopback" -}}
{{- end -}}
{{- end -}}
{{- if $launcher.probe.enabled -}}
{{- $probePort := int $launcher.probe.port -}}
{{- if or (lt $probePort 1) (gt $probePort 65535) -}}
{{- fail "launcher.probe.port must be between 1 and 65535" -}}
{{- end -}}
{{- if and (empty $launcher.probeAddr) (not $launcher.probe.bindHost) -}}
{{- fail "launcher.probe.bindHost must not be empty when launcher.probe.enabled=true and launcher.probeAddr is unset" -}}
{{- end -}}
{{- if not (has $launcher.probe.liveness.path (list "/healthz")) -}}
{{- fail "launcher.probe.liveness.path must be /healthz; the launcher probe serves only /healthz and /metrics" -}}
{{- end -}}
{{- if not (has $launcher.probe.readiness.path (list "/healthz")) -}}
{{- fail "launcher.probe.readiness.path must be /healthz; the launcher probe serves only /healthz and /metrics" -}}
{{- end -}}
{{- end -}}
{{- if and .Values.secrets.create (empty $launcher.credentialSecret.name) -}}
{{- $launcherCredential := index .Values.secrets.values $launcher.credentialSecret.key | default "" -}}
{{- if or (empty $launcherCredential) (not (hasPrefix "ma_lau_" $launcherCredential)) (contains "\n" (trim $launcherCredential)) -}}
{{- fail (printf "secrets.values.%s must be one plaintext ma_lau_... value (43 url-safe characters after the prefix) when launcher.enabled=true and the chart Secret is used" $launcher.credentialSecret.key) -}}
{{- end -}}
{{- end -}}
{{- if empty $launcher.profiles -}}
{{- fail "launcher.enabled=true requires at least one launcher.profiles entry" -}}
{{- end -}}
{{- $profileNames := list -}}
{{- $hasLocalProcess := false -}}
{{- range $index, $profile := $launcher.profiles -}}
{{- if not (regexMatch "^[a-z0-9][a-z0-9._-]{0,63}$" ($profile.name | default "")) -}}
{{- fail (printf "launcher.profiles[%d].name must match ^[a-z0-9][a-z0-9._-]{0,63}$" $index) -}}
{{- end -}}
{{- if hasKey $profile "stop_on_release" -}}
{{- if not (kindIs "bool" $profile.stop_on_release) -}}
{{- fail (printf "launcher.profiles[%d].stop_on_release must be true or false" $index) -}}
{{- end -}}
{{- end -}}
{{- $profileNames = append $profileNames $profile.name -}}
{{- $provider := $profile.provider | default "" -}}
{{- if not (has $provider (list "local-process" "external-spec")) -}}
{{- fail (printf "launcher.profiles[%d].provider must be local-process or external-spec" $index) -}}
{{- end -}}
{{- if eq $provider "external-spec" -}}
{{- if $profile.worker_args -}}
{{- fail (printf "launcher.profiles[%d].worker_args is not allowed for external-spec profiles" $index) -}}
{{- end -}}
{{- if not (hasPrefix "/" ($profile.command | default "")) -}}
{{- fail (printf "launcher.profiles[%d].command must be an absolute path for external-spec profiles" $index) -}}
{{- end -}}
{{- if empty $profile.run_args -}}
{{- fail (printf "launcher.profiles[%d].run_args is required for external-spec profiles" $index) -}}
{{- end -}}
{{- if empty $profile.inspect_args -}}
{{- fail (printf "launcher.profiles[%d].inspect_args is required for external-spec profiles" $index) -}}
{{- end -}}
{{- if empty $profile.remove_args -}}
{{- fail (printf "launcher.profiles[%d].remove_args is required for external-spec profiles" $index) -}}
{{- end -}}
{{- else -}}
{{- $hasLocalProcess = true -}}
{{- if or $profile.command $profile.run_args $profile.inspect_args $profile.remove_args $profile.list_args $profile.image -}}
{{- fail (printf "launcher.profiles[%d] is local-process and cannot set command, run_args, inspect_args, remove_args, list_args, or image" $index) -}}
{{- end -}}
{{- end -}}
{{- $effectiveDeployment := $profile.deployment_profile | default (ternary "development" "production" (eq $provider "local-process")) -}}
{{- $effectiveSandbox := $profile.sandbox_provider | default (ternary "local" "container" (eq $provider "local-process")) -}}
{{- if not (has $effectiveDeployment (list "development" "production")) -}}
{{- fail (printf "launcher.profiles[%d].deployment_profile must be development or production" $index) -}}
{{- end -}}
{{- if not (has $effectiveSandbox (list "local" "container" "kubernetes")) -}}
{{- fail (printf "launcher.profiles[%d].sandbox_provider must be local, container, or kubernetes" $index) -}}
{{- end -}}
{{- if and (eq $effectiveDeployment "production") (eq $effectiveSandbox "local") -}}
{{- fail (printf "launcher.profiles[%d] cannot combine deployment_profile=production with sandbox_provider=local" $index) -}}
{{- end -}}
{{- if and (eq $.Values.deploymentProfile "production") (ne $effectiveDeployment "production") -}}
{{- fail (printf "launcher.profiles[%d] must set deployment_profile=production when deploymentProfile=production" $index) -}}
{{- end -}}
{{- if and (eq $.Values.deploymentProfile "production") (eq $effectiveSandbox "local") -}}
{{- fail (printf "launcher.profiles[%d] must use sandbox_provider=container or kubernetes when deploymentProfile=production" $index) -}}
{{- end -}}
{{- end -}}
{{- range $required := list $wl.defaultProfile $launcher.defaultProfile -}}
{{- if not (has $required $profileNames) -}}
{{- fail (printf "launcher.profiles must include profile %q referenced by server.workerLaunch.defaultProfile or launcher.defaultProfile" $required) -}}
{{- end -}}
{{- end -}}
{{- if and $hasLocalProcess (not (hasPrefix "/" ($launcher.workerBinary | default ""))) -}}
{{- fail "launcher.workerBinary must be an absolute path when a local-process profile is configured" -}}
{{- end -}}
{{- end -}}
{{- if .Values.ingress.enabled -}}
{{- range .Values.ingress.hosts -}}
{{- range .paths -}}
{{- $rawPath := .path | default "" -}}
{{- $path := clean (printf "/%s" (trimPrefix "/" $rawPath)) -}}
{{- $exposesInternal := or (hasPrefix "/internal" $path) (hasPrefix $path "/internal") -}}
{{- $exposesMetrics := or (hasPrefix "/metrics" $path) (hasPrefix $path "/metrics") -}}
{{- if or (eq $rawPath "") (eq $path "/") $exposesInternal $exposesMetrics -}}
{{- fail (printf "ingress path %q (normalized %q) would expose /internal/launcher/** or /metrics; route explicit public prefixes such as /v1, /user-profiles, /healthz, and /readyz, and keep /internal/launcher/** and /metrics off the public Ingress (NetworkPolicy is L3/L4 and cannot filter paths)" $rawPath $path) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
