{{- define "pulsestream.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 40 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 40 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Call with (dict "root" $ "component" "name") */}}
{{- define "pulsestream.selectorLabels" -}}
app.kubernetes.io/name: {{ .root.Chart.Name }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "pulsestream.labels" -}}
{{ include "pulsestream.selectorLabels" . }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
{{- end -}}

{{- define "pulsestream.secretName" -}}
{{- .Values.existingSecret | default (printf "%s-db" (include "pulsestream.fullname" .)) -}}
{{- end -}}

{{/* A Spring Boot service: Deployment + Service. Call with (dict "root" $ "component" "x" "svc" .Values.x "autoscaled" bool) */}}
{{- define "pulsestream.app" -}}
{{- $full := include "pulsestream.fullname" .root -}}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $full }}-{{ .component }}
  labels:
    {{- include "pulsestream.labels" . | nindent 4 }}
spec:
  {{- if not .autoscaled }}
  replicas: {{ .svc.replicas }}
  {{- end }}
  selector:
    matchLabels:
      {{- include "pulsestream.selectorLabels" . | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "pulsestream.labels" . | nindent 8 }}
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: {{ .svc.port | quote }}
        prometheus.io/path: /actuator/prometheus
        checksum/config: {{ include (print .root.Template.BasePath "/configmap.yaml") .root | sha256sum }}
    spec:
      enableServiceLinks: false
      automountServiceAccountToken: false
      terminationGracePeriodSeconds: 40
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: {{ .component }}
          image: "{{ .root.Values.image.registry }}pulsestream/{{ .component }}:{{ .root.Values.image.tag }}"
          imagePullPolicy: {{ .root.Values.image.pullPolicy }}
          ports:
            - name: http
              containerPort: {{ .svc.port }}
          envFrom:
            - configMapRef:
                name: {{ $full }}-config
          env:
            - name: SPRING_DATASOURCE_USERNAME
              valueFrom:
                secretKeyRef:
                  name: {{ include "pulsestream.secretName" .root }}
                  key: POSTGRES_USER
            - name: SPRING_DATASOURCE_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "pulsestream.secretName" .root }}
                  key: POSTGRES_PASSWORD
          # The startup probe allows up to 2.5 minutes before liveness takes over.
          startupProbe:
            httpGet: { path: /actuator/health/liveness, port: http }
            periodSeconds: 5
            failureThreshold: 30
          livenessProbe:
            httpGet: { path: /actuator/health/liveness, port: http }
            periodSeconds: 10
            failureThreshold: 3
          readinessProbe:
            httpGet: { path: /actuator/health/readiness, port: http }
            periodSeconds: 5
            failureThreshold: 3
          resources:
            {{- toYaml .svc.resources | nindent 12 }}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - name: tmp
              mountPath: /tmp
      volumes:
        - name: tmp
          emptyDir: {}
---
apiVersion: v1
kind: Service
metadata:
  name: {{ $full }}-{{ .component }}
  labels:
    {{- include "pulsestream.labels" . | nindent 4 }}
spec:
  selector:
    {{- include "pulsestream.selectorLabels" . | nindent 4 }}
  ports:
    - name: http
      port: {{ .svc.port }}
      targetPort: http
{{- end -}}
