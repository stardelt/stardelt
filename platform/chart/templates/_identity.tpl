{{/*
External hostname of one platform app, resolved like templates/ingress.yaml:
`ingress.hosts.<name>` wins, else `<sub>.<platform.baseDomain>` (or the base
domain itself when sub is empty), else "".
Usage: include "stardelt.appHost" (list $ "trino" "trino")
*/}}
{{- define "stardelt.appHost" -}}
{{- $root := index . 0 -}}
{{- $name := index . 1 -}}
{{- $sub := index . 2 -}}
{{- $base := $root.Values.platform.baseDomain | default "" -}}
{{- $override := index ($root.Values.ingress.hosts | default dict) $name | default "" -}}
{{- if $override -}}
{{- $override -}}
{{- else if and $base $sub -}}
{{- printf "%s.%s" $sub $base -}}
{{- else -}}
{{- $base -}}
{{- end -}}
{{- end -}}

{{/* Validated identity mode; fails the render on anything unknown. */}}
{{- define "stardelt.identityMode" -}}
{{- $mode := .Values.identity.mode | default "none" -}}
{{- if not (has $mode (list "none" "platform" "external")) -}}
{{- fail (printf "identity.mode must be one of none|platform|external, got %q" $mode) -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{/*
Scheme and host of the platform's Keycloak, the one derivation of the IdP address used by
stardelt.issuerUrl and KC_HOSTNAME: the explicit identity.issuerUrl override without
/realms/stardelt, else the public ingress host when ingress.enabled, else the in-cluster
Service.
*/}}
{{- define "stardelt.keycloakUrl" -}}
{{- $override := .Values.identity.issuerUrl | default "" -}}
{{- if $override -}}
{{- trimSuffix "/realms/stardelt" $override -}}
{{- else if .Values.ingress.enabled -}}
{{- printf "https://%s" (include "stardelt.appHost" (list . "keycloak" "id")) -}}
{{- else -}}
{{- printf "http://keycloak.%s.svc.cluster.local:8080" .Release.Namespace -}}
{{- end -}}
{{- end -}}

{{/* Issuer URL every component validates tokens against. */}}
{{- define "stardelt.issuerUrl" -}}
{{- $mode := include "stardelt.identityMode" . -}}
{{- if eq $mode "platform" -}}
{{- printf "%s/realms/stardelt" (include "stardelt.keycloakUrl" .) -}}
{{- else -}}
{{- .Values.identity.issuerUrl | default "" -}}
{{- end -}}
{{- end -}}

{{/* OAuth2 token endpoint components exchange client credentials at. */}}
{{- define "stardelt.tokenEndpoint" -}}
{{- $mode := include "stardelt.identityMode" . -}}
{{- if eq $mode "platform" -}}
{{- printf "%s/protocol/openid-connect/token" (include "stardelt.issuerUrl" .) -}}
{{- else -}}
{{- .Values.identity.tokenEndpoint | default "" -}}
{{- end -}}
{{- end -}}

{{/* The token endpoint a workload inside the cluster exchanges client credentials at: the
platform Keycloak's own Service for `platform`, the provider's `tokenEndpoint` for
`external`. A task mints its token here so its egress needs no private address (#3103). */}}
{{- define "stardelt.tokenEndpointInCluster" -}}
{{- $mode := include "stardelt.identityMode" . -}}
{{- if eq $mode "platform" -}}
{{- printf "http://keycloak.%s.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/token" .Release.Namespace -}}
{{- else -}}
{{- .Values.identity.tokenEndpoint | default "" -}}
{{- end -}}
{{- end -}}

{{/* JWKS URL a component without discovery reads: in-cluster Keycloak for `platform`, the
provider's `jwksUri` for `external`. */}}
{{- define "stardelt.jwksUri" -}}
{{- $mode := include "stardelt.identityMode" . -}}
{{- if eq $mode "platform" -}}
{{- printf "http://keycloak.%s.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/certs" .Release.Namespace -}}
{{- else -}}
{{- .Values.identity.jwksUri | default "" -}}
{{- end -}}
{{- end -}}

{{/*
Value of an existing Secret key (kept across `helm upgrade`), else a fresh
random one. Usage: include "stardelt.secretValue" (list $ "secret-name" "key")
`helm template` has no cluster to look up, so it always shows fresh values.
*/}}
{{- define "stardelt.secretValue" -}}
{{- $root := index . 0 -}}
{{- $name := index . 1 -}}
{{- $key := index . 2 -}}
{{- $existing := lookup "v1" "Secret" $root.Release.Namespace $name -}}
{{- if and $existing $existing.data (hasKey $existing.data $key) -}}
{{- index $existing.data $key -}}
{{- else -}}
{{- randAlphaNum 48 | b64enc -}}
{{- end -}}
{{- end -}}

{{/*
Validates `identity.tokenEndpointCidrs`: at most eight canonical private IPv4 CIDRs, each
inside 10/8, 172.16/12 or 192.168/16 with a prefix of 8 to 32. The operator's
`identity::is_private_cidr` applies the same rule to the CRD; this guard keeps the chart's
contract key and egress twin from rendering a public, metadata, IPv6 or host-bit address.
*/}}
{{- define "stardelt.validateTokenEndpointCidrs" -}}
{{- $cidrs := .Values.identity.tokenEndpointCidrs | default list -}}
{{- if gt (len $cidrs) 8 -}}
{{- fail "identity.tokenEndpointCidrs takes at most 8 entries" -}}
{{- end -}}
{{- range $cidr := $cidrs -}}
{{- $parts := splitList "/" $cidr -}}
{{- if ne (len $parts) 2 -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)" $cidr) -}}
{{- end -}}
{{- $octets := splitList "." (first $parts) -}}
{{- if ne (len $octets) 4 -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)" $cidr) -}}
{{- end -}}
{{- $values := list -}}
{{- range $octet := $octets -}}
{{- if not (regexMatch "^[0-9]{1,3}$" $octet) -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)" $cidr) -}}
{{- end -}}
{{- if and (gt (len $octet) 1) (hasPrefix "0" $octet) -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)" $cidr) -}}
{{- end -}}
{{- $n := int $octet -}}
{{- if gt $n 255 -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)" $cidr) -}}
{{- end -}}
{{- $values = append $values $n -}}
{{- end -}}
{{- if not (regexMatch "^([89]|[12][0-9]|3[0-2])$" (last $parts)) -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)" $cidr) -}}
{{- end -}}
{{- $prefix := int (last $parts) -}}
{{- if or (lt $prefix 8) (gt $prefix 32) -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)" $cidr) -}}
{{- end -}}
{{- $address := add (mul (index $values 0) 16777216) (mul (index $values 1) 65536) (mul (index $values 2) 256) (index $values 3) -}}
{{- $block := 1 -}}
{{- range $i := until (int (sub 32 $prefix)) -}}
{{- $block = mul $block 2 -}}
{{- end -}}
{{- if ne (mod $address $block) 0 -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s has host bits set; write the network address" $cidr) -}}
{{- end -}}
{{- $first := index $values 0 -}}
{{- $second := index $values 1 -}}
{{- if not (or (eq $first 10) (and (eq $first 172) (ge $second 16) (le $second 31)) (and (eq $first 192) (eq $second 168))) -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)" $cidr) -}}
{{- end -}}
{{- $blockPrefix := int 8 -}}
{{- if and (eq $first 172) (ge $second 16) (le $second 31) -}}
{{- $blockPrefix = int 12 -}}
{{- end -}}
{{- if and (eq $first 192) (eq $second 168) -}}
{{- $blockPrefix = int 16 -}}
{{- end -}}
{{- if lt $prefix $blockPrefix -}}
{{- fail (printf "identity.tokenEndpointCidrs: %s is wider than the private range it starts in (10/8, 172.16/12 or 192.168/16)" $cidr) -}}
{{- end -}}
{{- end -}}
{{- end -}}
