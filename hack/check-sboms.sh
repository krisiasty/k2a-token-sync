#!/usr/bin/env bash
# Fails unless every SBOM in dist/ is one Dependency-Track can import and lists
# what it should. Syft exits zero when it finds nothing, so an SBOM with no
# packages, or with no licenses because the module cache was not found, would
# otherwise ship without anyone noticing.
#
# Each SBOM must:
#   - be CycloneDX 1.6, which Dependency-Track reads
#   - list Go modules, each with a license, except this module itself, which is
#     not in the module cache
#   - if it is an image SBOM, also list the base image's Debian packages
#   - list packages only, with no file entries
#   - carry no CPE on any Go module except the standard library, and keep the
#     standard library's (see hack/sbom.sh for why)
set -euo pipefail

dist=${DIST:-dist}
module=$(awk '/^module / { print $2; exit }' go.mod)

shopt -s nullglob
sboms=("${dist}"/*.cdx.json)
if [ "${#sboms[@]}" -eq 0 ]; then
  echo "::error::no SBOMs in ${dist}"
  exit 1
fi

failed=0
for sbom in "${sboms[@]}"; do
  image=false
  case "${sbom}" in
    *_image_*) image=true ;;
  esac
  problems=$(jq -r --arg self "pkg:golang/${module}@" --argjson image "${image}" '
    def cpes: [.cpe // empty] + [.properties[]? | select(.name == "syft:cpe23") | .value];
    [.components[]? | select((.purl // "") | startswith("pkg:golang/"))] as $go
    | [$go[] | select(.purl | startswith("pkg:golang/stdlib@"))] as $stdlib
    | [.components[]? | select((.purl // "") | startswith("pkg:deb/"))] as $deb
    | if .bomFormat != "CycloneDX" then "not a CycloneDX document"
      elif .specVersion != "1.6" then "CycloneDX \(.specVersion), not 1.6"
      elif ($go | length) == 0 then "lists no Go modules"
      elif $image and ($deb | length) == 0 then "lists no Debian packages from the base image"
      else
        ([.components[]? | select(.type == "file")] | length
          | select(. > 0) | "lists \(.) file entries, not only packages"),
        (if ($stdlib | length) == 0 then "lists no Go standard library"
         else $stdlib[] | select((.cpe // "") | startswith("cpe:2.3:a:golang:go:") | not)
           | "the Go standard library has no golang:go CPE" end),
        ($go[] | select(.purl | startswith("pkg:golang/stdlib@") | not)
          | select(cpes | length > 0)
          | "CPE on Go module \(.purl): \(cpes | join(", "))"),
        ($go[] | select((.purl | startswith($self)) or (.purl | startswith("pkg:golang/stdlib@")) | not)
          | select((.licenses // []) | length == 0)
          | "no license for \(.purl)")
      end
  ' "${sbom}")
  if [ -n "${problems}" ]; then
    while read -r problem; do
      echo "::error file=${sbom}::${problem}"
    done <<<"${problems}"
    failed=1
  fi
done

echo "checked ${#sboms[@]} SBOM(s)"
exit "${failed}"
