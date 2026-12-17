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
    [.components[]? | select((.purl // "") | startswith("pkg:golang/"))] as $go
    | [.components[]? | select((.purl // "") | startswith("pkg:deb/"))] as $deb
    | if .bomFormat != "CycloneDX" then "not a CycloneDX document"
      elif .specVersion != "1.6" then "CycloneDX \(.specVersion), not 1.6"
      elif ($go | length) == 0 then "lists no Go modules"
      elif $image and ($deb | length) == 0 then "lists no Debian packages from the base image"
      else $go[] | select((.purl | startswith($self)) | not)
        | select((.licenses // []) | length == 0)
        | "no license for \(.purl)"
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
